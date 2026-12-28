"""Resolve assisted input from reviewed evidence without asking for internal record IDs."""

import json

from . import issuer_profiles as profiles
from .financial_store import day, publish, require
from .history import digest, encode
from .share_disclosures import PROOF

SLOTS = ("oldest", "previous", "annual", "prior", "current")


def signed(data):
    return dict(data, id=digest(data))


def draft(db, row, kind, basis, fields):
    scope = dict(
        issuer=row["candidate"], symbol=row["input"], cutoff=row["cutoff"], stage=kind, basis=basis
    )
    path = (
        db.root / "assistance" / row["candidate"] / f"{row['cutoff']}-{kind}-{digest(scope)}.json"
    )
    if not path.exists():
        publish(path, encode(dict(scope=scope, approved=False, **fields)).encode())
    row.setdefault("forms", {})[kind] = path.relative_to(db.root).as_posix()
    data = json.loads(path.read_bytes())
    require(data["scope"] == scope and type(data["approved"]) is bool, "review scope")
    return data if data["approved"] else None


def review_end(mode, at, form):
    """Only an unchanged confirmation test may be rerun across a dated interval."""
    end = form.get("through", at)
    require(
        isinstance(end, str)
        and day(end) >= day(at)
        and (
            end == at or mode in ("retained-income-1", "reported-precision-1", "statement-lines-1")
        ),
        "dated confirmation only",
    )
    return end


def accounting(db, row, statement, doc):
    m = statement["mapping_ids"]
    if not set(SLOTS) <= m.keys():
        return doc
    events = {}
    for item in row["manifest"]["documents"]:
        report = item["report"]
        if item["requested"] and report["form"] in ("8-K", "8-K/A"):
            if item["state"] != "verified":
                return doc
            events[report["acc"]] = item["sources"][report["primary"]]
    basis = dict(mappings={k: m[k] for k in SLOTS}, events=events, case=digest(profiles.case(row)))
    d = draft(
        db,
        row,
        "accounts",
        basis,
        dict(
            treatment="",
            reason="",
            exclusions="",
            invalidate="",
            rollback="",
            events=dict.fromkeys(events, ""),
        ),
    )
    if d is None:
        return doc
    mode = d["treatment"]
    require(
        mode
        in (
            "deferred-units",
            "employee-plan",
            PROOF,
            "separate-retirement-1",
            "quarter-columns",
            "combined-capital",
            "retained-income-1",
            "reported-precision-1",
            "statement-lines-1",
        ),
        "named accounting review",
    )
    at = row["cutoff"]
    evidence = [m[k] for k in SLOTS]
    rule = dict(
        active=True,
        review="assisted",
        security=row["lead"]["identity"]["security"],
        since=at,
        through=review_end(mode, at, d),
        treatment=mode,
        evidence=evidence,
        **{k: d[k] for k in ("reason", "exclusions", "invalidate", "rollback")},
    )
    if mode in (
        "deferred-units",
        "employee-plan",
        PROOF,
        "quarter-columns",
        "separate-retirement-1",
    ):
        require(
            set(d["events"]) == set(events)
            and all(isinstance(t, str) and t.strip() for t in d["events"].values()),
            "read every selected event",
        )
        rule["events"] = {key: d["events"][acc] for acc, key in events.items()}
    elif mode == "statement-lines-1":
        from .statement_election import election

        election(d["field"], evidence, evidence)
        require(d.get("face_review") is True, "review face captions and competing claims")
        rule["face_review"] = True
        rule["field"] = d["field"]
    elif mode != "reported-precision-1":
        rule["evidence"] = [m["annual"]] if mode == "retained-income-1" else evidence[1:]
    if mode == "separate-retirement-1":
        credits = d.get("award_credits", {})
        require(
            isinstance(credits, dict)
            and set(credits) <= set(SLOTS[2:])
            and all(isinstance(v, str) and len(v) == 64 for v in credits.values()),
            "award credit references",
        )
        rule["award_credits"] = credits
    return profiles.migrate(db.root, row["candidate"], dict(decisions=[signed(rule)]))


def policy(db, row, key, s):
    """Preserve the analyst's selected parameters separately from reported company facts."""
    a = s["accounts"]
    i = s["identity"]
    at = i["cutoff"]
    treatment = {
        "deferred-units": "net-delivery",
        "employee-plan": "vesting-proxy",
        "combined-capital": "combined-replacement",
        None: "treasury-proxy",
    }.get(a.get("presentation"))
    if not treatment:
        return None
    params = dict(period=a["balance_date"])
    if treatment == "net-delivery":
        from .delivery_estimate import parameters

        params = parameters(a["balance_date"])
    elif treatment == "vesting-proxy":
        params.update(
            replacement="vested unit cost",
            tax="signed pool",
            carry="median",
            payout="no-cash-dividends",
            entitlement="unchanged",
            debt="gross coupon",
        )
    elif treatment == "combined-replacement":
        params.update(
            entitlement="unchanged",
            tax="pooled",
            carry="median",
            payout="repeat declarations",
            replacement="annual program",
            events="reviewed",
        )
    else:
        params.update(declared="", ex="", record="", payment="", amount=None)
    d = draft(
        db,
        row,
        "forecast",
        dict(financial=key, treatment=treatment),
        dict(
            hurdles=[0.08, 0.10, 0.12],
            continuation="level-residual-1",
            reason="",
            exclusions="",
            parameters=params,
        ),
    )
    if d is None:
        return None
    require(
        d["parameters"]["period"] == a["balance_date"]
        and d["reason"].strip()
        and d["exclusions"].strip(),
        "scope",
    )
    evidence = [s["mapping_ids"][k] for k in SLOTS]
    if treatment in ("vesting-proxy", "net-delivery"):
        evidence.extend(sorted(a["events"]))
    decision = signed(
        dict(
            schema="intervention-1",
            review="assisted",
            treatment=treatment,
            issuer=i["issuer"],
            security=i["issuer"] + ":" + i["listing"]["venue"] + ":common",
            since=at,
            through=at,
            evidence=evidence,
            parameters=d["parameters"],
            reason=d["reason"],
            exclusions=d["exclusions"],
        )
    )
    return dict(
        version="standalone-1",
        decision=decision,
        hurdles=d["hurdles"],
        continuation=d["continuation"],
        basis=digest([i, a, s["shares"]]),
    )


def price(db, row, uid, transport):
    from .close_sources import admit, archive_name
    from .ledger_market import ORIGIN

    at = row["cutoff"]
    model = db.get(uid, at)["data"]["value"]
    d = draft(
        db,
        row,
        "price",
        dict(estimate=uid, session=at),
        dict(
            policy="",
            settlement="",
            cusip="",
            last_split="",
            split_source="",
            distribution_source="",
            identity_source="",
            purpose="",
            reason="",
            references=[],
            fallback="",
            vintage="",
            reviewed_digest="",
        ),
    )
    if d is None:
        return None
    security = model["profile"]["security"]
    scope = dict(
        mode="automatic",
        tier="B",
        security=security,
        symbol=row["input"],
        session=at,
        settlement=d["settlement"],
        purpose=d["purpose"],
        cusip=d["cusip"],
    )
    url = "https://www.sec.gov/files/data/fails-deliver-data/" + archive_name(scope["settlement"])
    inst = dict(
        symbol=row["input"],
        security=security,
        currency="USD",
        basis="raw",
        session=at,
        through=at,
        entitlement=model["entitlement"].get("basis", "detached"),
        **{
            k: d[k]
            for k in ("last_split", "split_source", "distribution_source", "identity_source")
        },
    )
    require(
        all(inst.values())
        and d["purpose"].strip()
        and d["reviewed_digest"]
        and all(
            inst[k] in d["references"]
            for k in ("split_source", "identity_source", "distribution_source")
        ),
        "price references",
    )
    review = signed(
        dict(
            estimate=uid,
            scope=scope,
            instrument=inst,
            distribution=model["entitlement"],
            url=url,
            grant=db.grant(ORIGIN, url),
            **{
                k: d[k]
                for k in (
                    "policy",
                    "references",
                    "reason",
                    "reviewed_digest",
                    "fallback",
                    "vintage",
                )
            },
        )
    )
    return dict(admit(db, review, transport), vintage=review["vintage"])
