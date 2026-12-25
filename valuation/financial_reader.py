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
    period = data["accounts"]["periods"][slot]
    if period.get("adjustment", {}).get("role") == measure:
        slot = "comparative"
    ref = data["mapping_ids"][slot]
    mapping = db.get(ref, cutoff)
    require(mapping["kind"] == "mapping", "mapping")
    (obs,) = mapping["parents"]
    inventory = db.get(obs, cutoff)
    sources = [db.get(parent, cutoff)["data"] for parent in inventory["parents"]]
    inv = inventory["data"]["value"]
    details = []
    for alternative in mapping["data"]["value"]["alternatives"][measure]:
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
