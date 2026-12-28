"""Read-only financial snapshot interface. No engine, provider or parsing dependencies."""

from .financial_store import require


def reopen(db, key, cutoff):
    record = db.get(key, cutoff)
    require(record["kind"] == "financial", "financial ID required")
    data = record["data"]["value"]
    require(
        data["schema"] == "statements-1" and data["identity"]["cutoff"] == record["available"],
        "unrecognized financial snapshot",
    )
    return data


def trace(db, key, cutoff, slot, measure):
    data = reopen(db, key, cutoff)
    if slot == "trailing":
        require(measure in data["accounts"].get("trailing", {}), "unsupported trailing measure")
        return [
            dict(row, period=role, coefficient=sign)
            for role, sign in (("annual", 1), ("current", 1), ("prior", -1))
            for row in trace(db, key, cutoff, role, measure)
        ]
    period = data["accounts"]["periods"][slot]
    supplemental = period.get("adjusted_sources", {})
    if "adjusted_sources" in period:
        dependencies = {
            "liabilities": (
                "LiabilitiesCurrent",
                "OperatingLeaseLiabilityNoncurrent",
                "FinanceLeaseLiabilityNoncurrent",
                "LongTermDebtNoncurrent",
                "OtherLiabilitiesNoncurrent",
            ),
            "shares": ("issued", "treasury_shares"),
        }
        if (
            measure in dependencies
            and measure not in supplemental
            and measure not in period["reported"]
            and measure in period["values"]
        ):
            return [
                dict(row, component=name)
                for name in dependencies[measure]
                for row in trace(db, key, cutoff, slot, name)
            ]
    if (
        measure not in supplemental
        and measure in period["values"]
        and measure not in period["reported"]
        and period.get("adjustment", {}).get("role") != measure
    ):
        inputs = {
            "parent": ("assets", "liabilities", "total", "book", "minority"),
            "income": ("profit", "outside"),
            "participation": ("income", "allocated"),
            "issued_less_treasury": ("issued", "treasury_shares"),
        }
        return [
            dict(row, component=name)
            for name in inputs[measure]
            if name in period["values"]
            for row in trace(db, key, cutoff, slot, name)
        ]

    column = None
    if period.get("adjustment", {}).get("role") == measure:
        if period["adjustment"].get("column"):
            column = period["adjustment"]["evidence"]
        else:
            slot = "comparative"
    ref = data["mapping_ids"][slot]
    mapping = db.get(ref, cutoff)
    require(mapping["kind"] == "mapping", "mapping")
    (obs,) = mapping["parents"]
    inventory = db.get(obs, cutoff)
    sources = [db.get(parent, cutoff)["data"] for parent in inventory["parents"]]
    inv = inventory["data"]["value"]
    details = []
    mapped = mapping["data"]["value"]
    selected = supplemental[measure] if measure in supplemental else mapped["alternatives"][measure]
    if column:
        selected = [r for r in mapped["equity_columns"] if r["key"] in column]
        require(len(selected) == len(column), "column evidence")
    for alternative in selected:
        row = inv["rows"][alternative["ordinal"]]
        (source,) = [r for r in sources if r["sha256"] == row["sha256"]]
        require(row["key"] == alternative["key"], "broken locator")
        details.append(
            dict(
                source=source,
                row=row,
                context=inv["contexts"][row["context"]],
                unit=inv["units"][row["unit"]],
            )
        )
    return details


def estimate_parents(db, key, at, model):
    """Verify the exact decision attached to a dated financial estimate."""
    parents = [key]
    if "judgment" in model:
        judgment = db.get(model["judgment"], at)
        require(
            judgment["kind"] == "decision"
            and judgment["data"]["value"] == model["assumptions"]["decision"]
            and judgment["data"]["value"]["scope"]["basis"]["financial"] == key,
            "rights decision",
        )
        parents.append(model["judgment"])
    return sorted(parents)
