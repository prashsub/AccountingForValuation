"""Read-only dimensional projection of one authorized frozen ledger row."""

from .financial_reader import trace
from .financial_store import require
from .history import digest
from .ledger_view import view
from .metric_view import DEFINITIONS, UNITS, VERSION

METRICS = ("income", "book", "trailing", "owner", "anchor", "price", "gap", "growth")


def project(db, item, quote=None):
    """Resolve current permissions first. Never accept a saved report as authority."""
    row = view(db, item, quote)
    result = dict(
        schema="ledger-metrics-1",
        definitions={k: list(DEFINITIONS[k]) for k in METRICS},
        status=row["status"],
        issues=row["issues"],
        cutoff=row["cutoff"],
        alias=row["symbol"],
        facts={},
        links={},
        contributions={},
        measures={},
        quotes={},
        sources={},
        decision=[],
    )
    if "statements" not in row:
        return result

    s = row["statements"]
    at = row["cutoff"]
    identity = s["identity"]
    snapshot = row["financial"]
    result["decision"] = s["decisions"]
    periods = s["accounts"]["periods"]
    reconciled = s["status"] == "reconciled"
    model = row.get("model")
    market = row.get("market")
    match = None

    def add(metric, value, period, *, slot=None, rate=None, reason=None):
        linked = metric in ("price", "gap", "growth")
        forward = metric in ("owner", "anchor", "gap", "growth")
        unit = UNITS[metric]
        data = dict(
            issuer=identity["issuer"],
            security=identity["security"],
            cutoff=at,
            snapshot=snapshot,
            metric=metric,
            version=VERSION,
            period=period,
            scenario=rate,
            unit=unit,
            currency="USD" if "USD" in unit else None,
            estimate=row.get("estimate") if forward else None,
            quote=match if linked else None,
            method=method if forward else "raw-close" if linked else "statements-1",
        )
        key = digest(data)
        require(key not in result["measures"], "duplicate assessment grain")
        edges = set()
        groups = {}
        if slot and value is not None:
            for detail in trace(db, snapshot, at, slot, "income" if slot == "trailing" else metric):
                obs = detail["row"]
                fact = {k: detail[k] for k in ("source", "context", "unit", "row")}
                fid = obs["key"]
                require(result["facts"].setdefault(fid, fact) == fact, "conflicting observation")
                edges.add(fid)
                role = detail.get("period", slot)
                group = groups.setdefault(
                    role,
                    dict(
                        mapping=s["mapping_ids"][role],
                        coefficient=detail.get("coefficient", 1),
                        alternatives=[],
                    ),
                )
                if fid not in group["alternatives"]:
                    group["alternatives"].append(fid)
            require(edges, "missing lineage")
        result["links"][key] = sorted(edges)
        if groups:
            result["contributions"][key] = groups
        result["measures"][key] = dict(
            data,
            value=value,
            state="available" if value is not None else "withheld",
            reason=(reason or row["issues"] or "Missing financial evidence")
            if value is None
            else None,
        )

    result["assessment"] = digest([item, row.get("comparison")])
    method = db.get(row["estimate"], at)["version"] if model else None
    result["mappings"] = s["mapping_ids"]
    for slot, metric in (("annual", "income"), ("current", "book"), ("trailing", "trailing")):
        period = periods.get("current" if slot == "trailing" else slot, {})
        values = (
            s["accounts"].get("trailing", {}) if slot == "trailing" else period.get("values", {})
        )
        amount = values.get("income" if slot == "trailing" else metric) if reconciled else None
        add(metric, amount, period.get("source", {}).get("end"), slot=slot)

    forecast = model["forecast"] if model else {}
    add("owner", forecast.get("earnings"), forecast.get("end"))
    scenarios = {}
    if market:
        q = market["quote"]
        require(
            q["security_id"] == model["profile"]["security"]
            and q["session"] == at
            and q["currency"] == "USD"
            and q["basis"] == "raw",
            "incompatible close",
        )
        match = row["comparison"]
        parents = db.get(match, quote["vintage"])["parents"]
        origins = []
        for uid in parents:
            if uid == row["estimate"]:
                continue
            receipt = db.get(uid, quote["vintage"])
            source = receipt["data"]
            require(receipt["kind"] == "source" and source["identity"]["session"] == at, "receipt")
            origins.append(source["origin"])
            result["sources"][uid] = dict(
                origin=source["origin"],
                observed=source["observed"],
                sha256=source["sha256"],
                session=at,
                security=identity["security"],
                currency=q["currency"],
                basis=q["basis"],
                close=q["close"],
            )
        require(origins and sorted(origins) == q["origins"], "origin mismatch")
        result["quotes"][match] = dict(q, receipts=sorted(result["sources"]))
        scenarios = {x["rate"]: x for x in market["rows"]}
        require(
            len(scenarios) == len(market["rows"])
            and set(scenarios) == {x["rate"] for x in model["anchors"]["rows"]},
            "scenario mismatch",
        )
    add("price", float(market["quote"]["close"]) if market else None, at)
    if model:
        for anchor in model["anchors"]["rows"]:
            rate = anchor["rate"]
            add("anchor", anchor["dated"], at, rate=rate)
            comparison = scenarios.get(rate, {})
            for metric in ("gap", "growth"):
                add(metric, comparison.get(metric), at, rate=rate, reason=comparison.get("reason"))
    return result
