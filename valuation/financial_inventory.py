"""Pinned ticker runs and original request lists. No discovery, parsing or estimates."""

import json
import re
from pathlib import Path

from .financial_platform import statements
from .financial_reader import estimate_parents
from .financial_store import day, require
from .history import digest
from .intake_coverage import stop


def pinned(root, folder, key):
    require(re.fullmatch("[0-9a-f]{64}", key), "invalid ledger address")
    data = json.loads((Path(root) / folder / (key + ".json")).read_bytes())
    require(digest(data) == key, "changed " + folder)
    return data


def requests(original, pairs):
    """Every attempt must map once. An exclusion can never hide a benchmark row."""
    if original is None:
        return [dict(symbol=s, alias=s, cutoff=d, excluded=[]) for s, d in pairs]
    require(original["schema"] == "request-list-1", "request version")
    rows = original["rows"]
    seen = set()
    used = set()
    for item in rows:
        symbol, alias, at = item["symbol"], item["alias"], day(item["cutoff"])
        require(symbol.strip() and alias.strip() and (symbol, at) not in seen, "duplicate request")
        seen.add((symbol, at))
        reasons = item["excluded"]
        require(isinstance(reasons, list) and all(x.strip() for x in reasons), "exclusions")
        key = alias, at
        if reasons or item.get("unattempted"):
            require(key not in pairs, "excluded attempt")
        else:
            require(key in pairs and key not in used, "unmatched request")
            used.add(key)
    require(used == set(pairs), "incomplete request list")
    return rows


def profile(db, plan, trail):
    cover = plan.get("verified_issuer")
    if not cover:
        require("issuer" not in trail, "unexpected profile")
        return None
    issuer = cover["issuer"]
    require(re.fullmatch("[0-9]{10}", issuer) and issuer == trail["issuer"], "issuer")
    path = db.root / "issuers" / (issuer + ".json")
    versions = json.loads(path.read_bytes())
    doc = versions["versions"][trail["profile"]]
    require(
        versions["schema"] == "issuer-history-1"
        and digest(doc) == trail["profile"]
        and doc["issuer"] == issuer
        and doc["schema"] == "issuer-1",
        "profile version",
    )
    matches = [
        k
        for k, c in doc["cases"].items()
        if c["cutoff"] == plan["cutoff"]
        and c["alias"] == plan["input"]
        and c["cover"] == cover
        and k == digest(c)
    ]
    require(matches, "missing dated profile")
    return doc


def compare(db, estimate, pointer, at):
    if not pointer:
        return None
    try:
        rec = db.get(pointer["comparison"], pointer["vintage"])
        data = rec["data"]["value"]
        require(
            rec["kind"] == "comparison"
            and set(rec["parents"]) == {estimate, pointer["source"]}
            and data["schema"] == "comparison-1"
            and data["review"]["estimate"] == estimate
            and data["quote"]["session"] == at,
            "comparison scope",
        )
        return data
    except (KeyError, ValueError, OSError, TypeError):
        return None


def index(db, run_id):
    run = pinned(db.root, "runs", run_id)
    require(run["schema"] == "ticker-review-1", "run schema")
    plan = pinned(db.root, "plans", run["plan"])
    accounts = pinned(db.root, "accounts", run["accounts"])
    require(
        plan["schema"] == "intake-1" and accounts["schema"] == "accounts-1", "unsupported records"
    )
    rows = {}
    for i, (p, a, t) in enumerate(
        zip(plan["rows"], accounts["rows"], run["profiles"], strict=True)
    ):
        key = p["input"], p["cutoff"]
        require(key not in rows and key == (a["input"], a["cutoff"]), "attempt order")
        rows[key] = i, p, a, t
    return run, plan["vintage"], rows


def evidence(db, p, vintage):
    for key in set(p.get("lookup", []) + p.get("catalog", {}).get("pages", [])):
        require(db.get(key, vintage)["kind"] == "source", "discovery receipt")
    docs = [d for d in p.get("manifest", {}).get("documents", []) if d["requested"]]
    chosen = [*([p["cover"]] if "cover" in p else []), *docs]
    receipts = set()
    for doc in chosen:
        for key in doc["sources"].values():
            if key not in receipts:
                rec = db.get(key, p["cutoff"])
                require(
                    rec["kind"] == "source"
                    and rec["data"]["identity"]["accession"] == doc["report"]["acc"],
                    "document receipt",
                )
                receipts.add(key)
    if p.get("verified_issuer"):
        require(p["verified_issuer"]["source"] in receipts, "cover receipt")
    selection = p.get("selection", {})
    return dict(
        discovery=bool(selection.get("cover") and not selection["missing"]),
        admission=bool(docs) and all(x["state"] == "verified" for x in chosen),
        requested=len(docs),
        admitted=sum(x["state"] == "verified" for x in docs),
        receipts=sorted(receipts),
        lookup=p.get("lookup", []),
        pending=[
            dict(accession=x["report"]["acc"], state=x["state"], gap=x.get("gap"))
            for x in chosen
            if x["state"] != "verified"
        ],
    )


def baseline(db, run, i, account, view, trail):
    frozen = pinned(db.root, "frozen", run["frozen"])
    item = frozen["rows"][i]
    require(
        frozen["schema"] == "frozen-1"
        and all(item.get(k) == account.get(k) for k in ("input", "cutoff", "financial")),
        "frozen row",
    )
    info = dict(issues=item["issues"])
    if view:
        info["statements"] = view
    uid = item.get("estimate")
    if uid:
        rec = db.get(uid, item["cutoff"])
        model = rec["data"]["value"]
        require(
            rec["kind"] == "estimate"
            and rec["parents"] == estimate_parents(db, view["financial"], item["cutoff"], model)
            and model["schema"] == "forward-1"
            and model["identity"] == view["identity"]
            and digest(model["assumptions"]) == trail["policy"],
            "estimate scope",
        )
        info["model"] = model
        market = compare(db, uid, run["quotes"].get(uid), item["cutoff"])
        if market:
            info["market"] = market
    return info


ACTIONS = {
    "identity": "Resolve the dated listing, class and venue.",
    "discovery": "Verify the filing calendar and available history.",
    "admission": "Check missing originals against the filing index and cutoff.",
    "extraction": "Inspect the admitted original and reader support.",
    "normalization": "Resolve competing periods, contexts or units.",
    "common_claim": "Reconcile equity, share changes and allocation to common.",
    "valuation": "Review the dated claim, subsequent events and method assumptions.",
    "price": "Verify a permitted close on the same date and basis.",
    "inversion": "Review the hurdle and economic domain of the inverse.",
    None: "Recheck at the next filing.",
}


def inventory(db, run_id, original=None, *, ticker=None, cutoff=None, evaluate=None):
    run, vintage, entries = index(db, run_id)
    results = []
    for request in requests(original, entries):
        alias, at = request["alias"], request["cutoff"]
        if (ticker and ticker not in (request["symbol"], alias)) or (cutoff and cutoff != at):
            continue
        pair = alias, at
        row = dict(
            request=request,
            attempted=pair in entries,
            levels=dict(L1=False, L2=False, L3=False, L4=False),
            methods={},
            refresh="unknown",
            price=None,
            growth=None,
        )
        results.append(row)
        if pair not in entries:
            row.update(
                stop="excluded" if request["excluded"] else "unattempted",
                detail=request["excluded"] or request["unattempted"],
                next=request.get("next") or "Review the security and support boundary separately.",
            )
            continue
        i, p, a, t = entries[pair]
        try:
            stages = evidence(db, p, vintage)
            doc = profile(db, p, t)
            key = a.get("financial")
            view = statements(db, key, at) if key else None
            if view:
                ident = view["identity"]
                require(
                    ident["symbol"] == alias
                    and ident["cutoff"] == at
                    and ident["issuer"] == t["issuer"]
                    and ident["listing"] == p["identity"],
                    "snapshot scope",
                )
            info = (
                baseline(db, run, i, a, view, t) if evaluate is None else dict(issues=a["issues"])
            )
            if evaluate is not None:
                if view:
                    info["statements"] = view
                methods = evaluate(db, run, p, a, t, doc, view)
                row["methods"] = methods
                penman = methods.get("penman", {})
                result = penman.get("output")
                if result:
                    info["model"] = result
                    if penman.get("comparison"):
                        info["market"] = penman["comparison"]
            stage, detail = stop(p, info)
            if evaluate is not None and "penman" not in row["methods"] and stage == "valuation":
                failures = [m["reason"] for m in row["methods"].values() if not m.get("eligible")]
                stage = "method" if failures else None
                detail = failures[0] if failures else None
            if stage == "valuation" and row["methods"].get("penman", {}).get("reason"):
                detail = row["methods"]["penman"]["reason"]
            if view:
                row["levels"].update(view["levels"])
            row["levels"]["L3"] = bool(
                info.get("model") or any(m.get("output") for m in row["methods"].values())
            )
            row.update(
                stages=stages,
                identity=p.get("identity"),
                issuer=t.get("issuer"),
                profile=t.get("profile"),
                classification=doc["classification"] if doc else None,
                financial=key,
                statements=view,
                extraction=bool(view and view["observations"]),
                normalization=bool(view and view["levels"]["L2"]),
                reconciled=bool(view and view["status"] == "reconciled"),
                stop=stage,
                detail=detail,
                issues=info["issues"],
                reused=dict(
                    snapshot=bool(key),
                    decisions=[x["id"] for x in view["decisions"]] if view else [],
                ),
                next=ACTIONS.get(stage, "Inspect selected method results and requirements."),
            )
            if view:
                if any(c["baseline"] != c["current"] for c in view["confirmations"]):
                    row["refresh"] = "revalidated on a different filing"
                if any(
                    g["scope"]
                    in (
                        "reopen retained earnings confirmation",
                        "reopen reported precision",
                        "reopen statement lines",
                    )
                    for g in view["issues"]
                ):
                    row["refresh"] = "reopened for review"
            if (
                isinstance(detail, list)
                and set(detail) == {"current", "prior"}
                and stages["admission"]
            ):
                row["next"] = (
                    "Annual package only. Review interim eligibility without using a later filing."
                )
            if evaluate is None or "penman" in row["methods"]:
                row.update(
                    penman=bool(info.get("model")),
                    price=info.get("market", {}).get("quote"),
                    growth=stage is None,
                )
        except (ValueError, KeyError, TypeError, OSError, IndexError, ArithmeticError) as exc:
            reason = "rights" if str(exc) == "rights" else "integrity"
            row.update(
                stop=reason,
                next="Restore source permissions."
                if reason == "rights"
                else "Verify record versions and lineage.",
            )
    require(results, "no matching requests")
    return dict(
        schema="financial-review-1",
        run=run_id,
        rows=results,
        counts=dict(
            requests=len(results),
            attempts=sum(x["attempted"] for x in results),
            excluded=sum(bool(x["request"]["excluded"]) for x in results),
            verified_issuers=len({x["issuer"] for x in results if x.get("issuer")}),
            financials=len({x["financial"] for x in results if x.get("financial")}),
            valid_growth=sum(x["growth"] is True for x in results)
            if any(x["growth"] is not None for x in results)
            else None,
        ),
    )
