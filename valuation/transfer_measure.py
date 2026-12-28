"""Compare frozen retrospective exception instances without inflating the denominator."""

from .financial_store import require
from .history import digest


def instance(ctx, operation):
    # A reused comparative is the same exception, even across different review dates.
    # This presentation is consolidated. A listing change is not a second balance.
    scope = None if operation == "positive-mezzanine-1" else ctx["security"]
    return digest([ctx[k] for k in ("issuer", "start", "end", "accession")] + [scope, operation])


def measure(keys, attempts, judgments):
    require(
        len(set(keys)) == len(keys) and set(keys) == set(attempts) == set(judgments),
        "incomplete or duplicate trial",
    )
    correct = false = abstained = misses = conflicts = 0
    for key in keys:
        a = attempts[key]
        j = judgments[key]
        applied = a["status"] == "applied"
        require(applied or a["after"] == a["before"], "unlogged effect")
        if applied:
            success = (
                a["after"] is not None
                and a["before"] is None
                and bool(a["decision"])
                and j["correct"] is True
                and j["independent"] is True
                and j["conflict"] is False
            )
            correct += int(success)
            false += int(not success)
            conflicts += int(j["conflict"] is True)
        else:
            abstained += 1
            misses += int(j["recoverable"] is True)
    return dict(
        instances=len(keys),
        correct=correct,
        false_applications=false,
        missed_conflicts=conflicts,
        unresolved=len(keys) - correct,
        abstentions=abstained,
        known_misses=misses,
        rate=correct / len(keys) if keys else None,
        suspension_required=bool(false),
    )
