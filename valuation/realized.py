"""Reported parent and operating history. No forecast inputs or price access."""

from datetime import date, timedelta

from .component_bridge import Period
from .financial_store import day, require
from .operating_history import FLOW, STOCK
from .refresh_facts import BALANCES

FLOWS = ("sales", "operating", "income", "cash_flow", "cash_capex")
STOCKS = ("book", "shares")
PRODUCTIVE = "PaymentsToAcquireProductiveAssets"


def eligible(statement):
    for issue in statement["issues"]:
        require(
            "amendment" not in str(issue.get("scope", "")).lower(),
            "Review the amendment before comparing periods.",
        )
    require(statement["schema"] == "statements-1", "Unknown statement version.")


def following(end):
    return (date.fromisoformat(day(end)) + timedelta(days=1)).isoformat()


def anniversary(first, last):
    a, b = date.fromisoformat(first), date.fromisoformat(last)
    return a.year + 1 == b.year and (a.month, a.day) == (b.month, b.day)


def comparable(old, new):
    require(old["current"] == new["prior"], "Reconcile the changed opening filing or mapping.")
    require(old["basis"] == new["basis"], "Reconcile the changed investment definition.")
    require(
        new["start"] == following(old["end"]) and anniversary(old["end"], new["end"]),
        "Adjacent matching fiscal years required.",
    )


def inputs(db, s, slot):
    at = s["identity"]["cutoff"]
    p = s["accounts"]["periods"][slot]
    mid = s["mapping_ids"][slot]
    oid = s["observations"][slot]
    mapping = db.get(mid, at)
    obs = db.get(oid, at)
    require(
        mapping["kind"] == "mapping"
        and mapping["parents"] == [oid]
        and obs["kind"] == "observation"
        and mid == p["mapping"],
        "Broken mapping chain.",
    )
    data = mapping["data"]["value"]
    inv = obs["data"]["value"]
    doc = data["source"]
    require(
        doc == p["source"]
        and doc["acc"] == inv["accession"]
        and data["reported"] == p["reported"]
        and data["start"] == p["start"]
        and doc["form"] == ("10-K" if slot == "annual" else "10-Q")
        and day(doc["end"]) <= day(doc["available"]) <= day(at),
        "Check filing version, availability and mapped amounts.",
    )
    sources = [db.get(k, at)["data"] for k in obs["parents"]]
    (primary,) = [r for r in sources if r["identity"]["role"] == "primary"]
    require(
        primary["identity"]["issuer"] == s["identity"]["issuer"]
        and primary["identity"]["accession"] == doc["acc"]
        and primary["available"] == doc["available"],
        "Different filing scope.",
    )
    lineage = dict(
        mapping=mid,
        observation=oid,
        reader=obs["version"],
        mapper=mapping["version"],
        accession=doc["acc"],
        available=doc["available"],
        sha256=primary["sha256"],
        start=data["start"],
        end=doc["end"],
    )
    return data, inv, lineage


def selected(data, inventory, capex, stocks):
    # Period checks exact spans, undimensioned GAAP facts, units and duplicate precision.
    reader = Period(data, inventory)
    fields = {k: reader.pick(k, capex if k == "cash_capex" else FLOW[k]) for k in FLOWS}
    if stocks:
        for k in STOCKS:
            fields[k] = reader.pick(k, STOCK[k], instant=True, shares=k == "shares")
    for k, v in fields.items():
        if k != "cash_capex" or capex == FLOW[k]:
            require(data["reported"].get(k) == v, "Unresolved reported field: " + k)
        else:
            require(
                k not in data["reported"] and k not in data["conflicts"],
                "Competing investment tags.",
            )
    return fields, reader.sources


def actual(db, s):
    eligible(s)
    listing = s["identity"]["listing"]
    require(
        listing["instrument"] == "share"
        and listing["claim"] == "common"
        and listing.get("reporting_currency", "USD") == "USD"
        and listing.get("standard", "US-GAAP") == "US-GAAP",
        "Check parent and reporting basis.",
    )
    slots = ("annual", "prior", "current")
    parts = {k: inputs(db, s, k) for k in slots}
    annual, prior, current = (parts[k][2] for k in slots)
    require(
        annual["start"] == prior["start"]
        and prior["end"] < annual["end"]
        and following(annual["end"]) == current["start"]
        and anniversary(prior["end"], current["end"])
        and anniversary(annual["start"], current["start"]),
        "Check fiscal boundaries.",
    )
    basis = FLOW["cash_capex"] if "cash_capex" in parts["annual"][0]["reported"] else PRODUCTIVE
    values = {}
    lineage = {}
    for k, (data, inv, ref) in parts.items():
        fields, keys = selected(data, inv, basis, k != "annual")
        values[k] = fields
        lineage[k] = dict(ref, facts=keys)
    # The new interim's comparative column must independently reproduce the subtraction.
    prior_data = parts["prior"][0]
    check, comparative = selected(prior_data, parts["current"][1], basis, False)
    require(
        check["cash_capex"] == values["prior"]["cash_capex"],
        "Review the revised comparative investment amount.",
    )
    lineage["current"]["comparative"] = comparative
    # Optional instant disclosures explain the movement without imputing transactions.
    data, inventory, _ = parts["current"]
    aux = Period(data, inventory)
    components = {}
    for name in ("issued", "common", "oci", "capital", "retained"):
        if name not in data["reported"]:
            continue
        labels = {v["concept"] for v in data["alternatives"][name]}
        if len(labels) != 1:
            continue
        (tag,) = labels
        require(
            tag in ((BALANCES[name],) if isinstance(BALANCES[name], str) else BALANCES[name]),
            "balance tag",
        )
        amount = aux.pick(name, tag, instant=True, shares=name == "issued")
        require(amount == data["reported"][name], "balance conflict")
        components[name] = amount
    lineage["current"]["facts"].update(aux.sources)
    a, b, c = (values[k] for k in slots)
    flows = {k: a[k] - b[k] + c[k] for k in FLOWS}
    require(
        flows["sales"] > 0 and b["book"] > 0 and c["shares"] > 0 and b["shares"] > 0,
        "Positive sales, opening parent equity and shares required.",
    )
    return dict(
        start=following(prior["end"]),
        end=current["end"],
        basis=basis,
        current=current["mapping"],
        prior=prior["mapping"],
        lineage=lineage,
        components=components,
        amounts=dict(
            **flows,
            opening=b["book"],
            book=c["book"],
            shares=c["shares"],
            cash_after_capex=flows["cash_flow"] - flows["cash_capex"],
            margin=flows["operating"] / flows["sales"],
            intensity=flows["cash_capex"] / flows["sales"],
            reported_return=flows["income"] / b["book"],
        ),
    )


def realized(db, before, after):
    old, new = actual(db, before), actual(db, after)
    comparable(old, new)
    a, b = old["amounts"], new["amounts"]
    require(a["book"] == b["opening"], "Changed opening parent equity.")
    delta = {k: b[k] - a[k] for k in a}
    # The same two-period parent proxy as sustainability.transition.
    proxy = delta["income"] / delta["opening"] if delta["opening"] > 0 else None
    components = {
        k: new["components"][k] - v for k, v in old["components"].items() if k in new["components"]
    }
    book_fields = ("capital", "common", "retained", "oci")
    return dict(
        movement=components,
        other_book_change=delta["book"] - sum(components[k] for k in book_fields)
        if all(k in components for k in book_fields)
        else None,
        nonoutstanding_change=components["issued"] - delta["shares"]
        if "issued" in components
        else None,
        before=old,
        after=new,
        change=delta,
        incremental_parent_proxy=proxy,
        outside_operating_change=delta["income"] - delta["operating"],
        common_incremental_return=None,
        limitation="Parent income over opening equity includes nonoperating results and other equity changes. The incremental ratio uses changes in both amounts. It cannot establish the return on new operating projects or retained common capital.",
    )
