"""Local evidence-only precedent search and read-only proposal verification."""

from .financial_store import day, require
from .history import digest
from .pattern_match import ERRORS, OPERATION, check_original


def origins(db, keys, cutoff):
    pending, visited, sources = set(keys), set(), []
    while pending:
        key = pending.pop()
        if key in visited:
            continue
        visited.add(key)
        r = db.get(key, cutoff)
        if r["kind"] == "source":
            sources.append((key, r["data"]["identity"]["issuer"]))
        else:
            pending.update(r["parents"])
    return sorted(sources)


def search(
    repo, target, cutoff, terms, *, kinds=("investigation", "counterexample", "pattern", "decision")
):
    """Only source-bound metadata leaves search. Never copy earlier answer text."""
    words = set(terms.casefold().split())
    require(words and target.strip(), "query and excluded issuer required")
    results = []
    for uid in repo.heads():
        try:
            n = repo.get(uid, day(cutoff))["note"]
            if n["kind"] not in kinds or n["issuer"] == target or n["since"] > cutoff:
                continue
            body = " ".join(
                [n["rationale"], n["exclusions"], n["impact"], *n["alternatives"]]
            ).casefold()
            score = sum(w in body for w in words)
            if not score:
                continue
            sources = origins(repo.db, n["evidence"], cutoff)
            if not sources or {issuer for _, issuer in sources} != {n["issuer"]}:
                continue
            results.append(
                dict(
                    record=uid,
                    kind=n["kind"],
                    score=score,
                    known=n["known"],
                    expired=n["through"] < cutoff,
                    sources=[k for k, _ in sources],
                    disposition="contrary"
                    if n["kind"] == "counterexample" or n["review"] == "rejected"
                    else "context only",
                )
            )
        except ERRORS:
            continue
    return sorted(results, key=lambda x: (-x["score"], x["record"]))


def propose(db, ctx, latest):
    require(ctx["mapping"] == latest, "amended selection")
    proof = check_original(db, ctx)
    return dict(
        operation=OPERATION,
        context=digest(ctx),
        observation=proof["source"],
        citations={
            tag: [(r["ordinal"], r["key"]) for r in rows]
            for tag, rows in proof["citations"].items()
        },
        temporary=proof["values"]["redeemable"],
        basis="USD",
        equation="assets = liabilities + temporary + permanent",
        alternative="withhold on any inconsistency",
    )


def evaluate(db, ctx, proposal, *, latest):
    if not isinstance(proposal, dict) or not proposal:
        return dict(state="insufficient evidence")
    if proposal.get("operation") != OPERATION:
        return dict(state="unsupported")
    try:
        expected = propose(db, ctx, latest)
    except ERRORS:
        return dict(state="insufficient evidence")
    try:
        if digest(expected) == digest(proposal):
            return dict(state="corroborated line only", evidence=expected)
    except ERRORS:
        pass
    return dict(state="unsupported")
