"""Reviewed face-statement presentations. No allocation, extrapolation or model access."""

from decimal import Decimal

from .annual_notes import SHARES, USD, X
from .financial_store import require, scope
from .ledger_transform import review
from .statement_views import gaap, same_units

MODE = "statement-lines-1"
TEMPORARY = "RedeemableNoncontrollingInterestEquityCarryingAmount"
SHARE_TAGS = (
    "CommonStockSharesIssued",
    "TreasuryStockCommonShares",
    "CommonStockSharesOutstanding",
)
BASIS = ("assets", "liabilities", "balance_total", "total")
EXPENSES = ("ResearchAndDevelopmentExpense", "GeneralAndAdministrativeExpense")
MARKETING = ("MarketingExpense", "SellingAndMarketingExpense")
COST = ("CostOfRevenue", "CostOfGoodsAndServicesSold")


def election(policy, old, now):
    from .assistance import SLOTS

    require(old and old == now, "new filing")
    kind, slots = policy["kind"], policy["slots"]
    require(
        set(policy) == {"kind", "slots", "precision"}
        and kind in ("mezzanine", "gross", "operating", "outstanding")
        and isinstance(slots, list)
        and slots
        and len(set(slots)) == len(slots)
        and set(slots) <= set(SLOTS)
        and type(policy["precision"]) is bool,
        "statement scope",
    )
    return kind, slots


def exact(rows, name):
    require(rows and len({r["value"] for r in rows}) == 1, "missing or competing " + name)
    return rows[0]["value"]


def collect(inv, issuer, m, tags, instant):
    """Reject a bad same-scope point, even if another point would close the bridge."""
    items = {}
    for row in inv["rows"]:
        tag = gaap(row["concept"])
        if tag not in tags:
            continue
        c = inv["contexts"].get(row["context"], {})
        begin = None if instant else m["start"]
        end = m["source"]["end"]
        if c.get("scope") != "undimensioned" or (c["start"], c["end"] or c["instant"]) != (
            begin,
            end,
        ):
            continue
        shares = tag in SHARE_TAGS
        require(
            c["entity"] == issuer
            and not row["nil"]
            and not row["reason"]
            and row["accession"] == m["source"]["acc"]
            and (c["instant"] == end if instant else c["end"] == end)
            and same_units(inv["units"].get(row["unit"]), [[X + "unit", SHARES if shares else USD]])
            and (not shares or row["decimals"] in ("INF", "0")),
            "point scope or unit",
        )
        value = Decimal(row["value"])
        require(value.is_finite() and value == int(value), "nonintegral point")
        items.setdefault(tag, []).append(
            dict(
                key=row["key"],
                ordinal=row["ordinal"],
                concept=tag,
                context=row["context"],
                unit=row["unit"],
                decimals=row["decimals"],
                value=int(value),
                start=begin,
                end=end,
            )
        )
    return items


def tied(kind, points, reported):
    def point(tag):
        return exact(points.get(tag), tag)

    def one(tags):
        found = set(tags) & points.keys()
        require(len(found) == 1, "ambiguous cost basis")
        return point(found.pop())

    if kind == "mezzanine":
        transient = point(TEMPORARY)
        require(
            transient > 0
            and set(BASIS) <= reported.keys()
            and reported["assets"]
            == reported["balance_total"]
            == reported["liabilities"] + transient + reported["total"],
            "separate temporary interest",
        )
        values = {k: reported[k] for k in BASIS}
        if "book" in reported:
            require(
                "minority" in reported
                and reported["book"] + reported["minority"] == reported["total"],
                "permanent interests",
            )
            values.update(book=reported["book"], minority=reported["minority"])
        return dict(values, redeemable=transient)
    if kind == "outstanding":
        issued, treasury, out = SHARE_TAGS
        require(out not in points and point(issued) > point(treasury) > 0, "shares not supported")
        return {"shares": point(issued) - point(treasury)}
    require(
        kind in ("gross", "operating")
        and "sales" not in reported
        and not any(t.startswith("RevenueFromContractWithCustomer") for t in points),
        "sales basis",
    )
    sales = point("Revenues")
    cost = one(COST)
    if kind == "gross":
        require(sales == point("GrossProfit") + cost, "gross profit identity")
    else:
        require(
            "operating" in reported
            and sales
            == reported["operating"] + cost + one(MARKETING) + sum(point(k) for k in EXPENSES),
            "operating identity",
        )
    return {"sales": sales}


def confirm(db, rule, p):
    from .assistance import SLOTS
    from .ledger_profiles import duplicate_points
    from .refresh_facts import BALANCES

    identity = p["identity"]
    at = p["at"]
    require(
        review(rule, identity, at)
        and scope(identity["listing"], identity["symbol"], at) == identity,
        "scope",
    )
    require(rule["treatment"] == MODE and rule["face_review"] is True, "face review required")
    ids = [p["maps"][s][0] for s in SLOTS]
    kind, slots = election(rule["field"], rule["evidence"], ids)
    notes = []
    parents = []

    def load(slot, tags, instant):
        mid, m = p["maps"][slot]
        oid = p["observations"][slot]
        rec = db.get(mid, at)
        require(
            rec["kind"] == "mapping"
            and rec["version"] == "gaap-primary-4"
            and rec["parents"] == [oid]
            and rec["data"]["value"] == m,
            "mapping scope",
        )
        observation = db.get(oid, at)
        require(
            observation["kind"] == "observation" and observation["available"] <= at, "observation"
        )
        inv = observation["data"]["value"]
        require(
            inv["accession"] == m["source"]["acc"]
            and any(
                (doc := db.get(key, at)["data"]["identity"])["role"] == "primary"
                and doc["issuer"] == identity["issuer"]
                and doc["accession"] == inv["accession"]
                and doc["end"] == m["source"]["end"]
                for key in observation["parents"]
            ),
            "original scope",
        )
        parents.append(oid)
        return collect(inv, identity["issuer"], m, tags, instant)

    for slot in slots:
        mid, m = p["maps"][slot]
        reported = m["reported"]
        extra = {}
        if kind == "mezzanine":
            tags = {k: BALANCES[k] for k in ("assets", "liabilities", "total", "book", "minority")}
            tags["balance_total"] = "LiabilitiesAndStockholdersEquity"
            points = load(
                slot,
                [
                    *tags.values(),
                    TEMPORARY,
                    "TemporaryEquityCarryingAmount",
                    "RedeemablePreferredStockCarryingAmount",
                ],
                True,
            )
            require(points.keys() <= set(tags.values()) | {TEMPORARY}, "other temporary claims")
            for field, tag in tags.items():
                if tag in points or field in reported:
                    require(
                        exact(points.get(tag), tag) == reported.get(field), "conflicting balance"
                    )
        elif kind == "outstanding":
            require(slot in ("prior", "current") and "shares" not in reported, "interim only")
            points = load(slot, SHARE_TAGS, True)
            before = "previous" if slot == "prior" else "annual"
            base = load(before, SHARE_TAGS, True)
            require(p["maps"][before][1]["source"]["end"] < m["start"], "opening period")
            issued, treasury, out = SHARE_TAGS
            require(
                exact(base.get(issued), issued) == exact(points.get(issued), issued)
                and exact(base.get(issued), issued) - exact(base.get(treasury), treasury)
                == exact(base.get(out), out)
                > 0,
                "annual share corroboration",
            )
            extra = dict(corroboration=base, opening=p["maps"][before][0])
        else:
            points = load(
                slot,
                [
                    "Revenues",
                    "RevenueFromContractWithCustomerExcludingAssessedTax",
                    "RevenueFromContractWithCustomerIncludingAssessedTax",
                    "GrossProfit",
                    *COST,
                    *MARKETING,
                    *EXPENSES,
                    "OperatingIncomeLoss",
                ],
                False,
            )
            if kind == "operating":
                require(
                    exact(points.get("OperatingIncomeLoss"), "operating")
                    == reported.get("operating"),
                    "operating scope",
                )
        values = tied(kind, points, reported)
        require(not set(values).intersection(m["conflicts"]), "conflicting fields")
        notes.append(dict(slot=slot, mapping=mid, values=values, inputs=points, **extra))
    duplicates = []
    if rule["field"]["precision"]:
        duplicates, observations = duplicate_points(db, identity, ids)
        parents.extend(observations)
    key = db.put("decision", at, sorted(set(parents)), rule, MODE)
    return key, dict(
        decision=rule["id"],
        baseline=rule["evidence"],
        current=ids,
        lines=notes,
        points=duplicates,
        kind=kind,
        impact="Historical statement only. No claim or forecast approval.",
    )


def restore(period, entry):
    """Expose corroborated points without modifying the reported map or prior conflicts."""
    sources = period.setdefault("adjusted_sources", {})
    for field, value in entry["values"].items():
        require(field not in period["values"] or period["values"][field] == value, "changed point")
        period["values"][field] = value
        if field in ("sales", "redeemable"):
            sources[field] = entry["inputs"]["Revenues" if field == "sales" else TEMPORARY]
