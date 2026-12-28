"""Project authorized content at read time. Never use a prior report as financial input."""

from .financial_store import issue, require
from .onboarding import operating_gap


def view(db, row, quote=None):
    at = row["cutoff"]
    out = dict(symbol=row["input"], cutoff=at, issues=row["issues"], status="withheld")
    key = row.get("financial")
    if not key:
        return out
    try:
        from .financial_reader import reopen

        data = reopen(db, key, at)
        identity = data["identity"]
        require(identity["symbol"] == out["symbol"] and identity["cutoff"] == at, "listing")
        out.update(financial=key, status=data["status"], statements=data)
        if "period_check" in row:
            from .period_sensitivity import VERSION

            record = db.get(row["period_check"], at)
            check = record["data"]["value"]
            require(
                record["kind"] == "report"
                and record["available"] == at
                and record["version"] == VERSION
                and record["parents"] == [key]
                and check["schema"] == VERSION
                and check["identity"] == identity
                and check["period"] == data["accounts"]["balance_date"]
                and not row.get("estimate")
                and not quote,
                "invalid period check",
            )
            out.update(period_check=row["period_check"], sensitivity=check)
            return out
        if not row.get("estimate"):
            return out
        gap = operating_gap(identity["listing"])
        if gap:
            out["issues"] = [issue("unsupported", gap, [key])]
            return out
        uid = row["estimate"]
        record = db.get(uid, at)
        model = record["data"]["value"]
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
        require(
            record["kind"] == "estimate"
            and record["parents"] == sorted(parents)
            and model["identity"] == identity
            and model["schema"] == "forward-1",
            "estimate mismatch",
        )
        out.update(estimate=uid, status=model["status"], model=model)
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as e:
        reason = "rights" if str(e) == "rights" else "integrity"
        out["issues"] = [issue(reason, "financial or model access", [key])]
        return out
    try:
        require(quote, "no quote")
        record = db.get(quote["comparison"], quote["vintage"])
        c = record["data"]["value"]
        require(
            record["kind"] == "comparison"
            and uid in record["parents"]
            and c["schema"] == "comparison-1"
            and c["review"]["estimate"] == uid
            and c["quote"]["session"] == at,
            "wrong comparison",
        )
        out.update(comparison=quote["comparison"], market=c)
    except (OSError, KeyError, ValueError, TypeError):
        out["issues"] = [*out["issues"], issue("price", "matched historical close", [uid])]
    return out
