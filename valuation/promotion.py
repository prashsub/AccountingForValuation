"""Independent release gate for an optional, consolidated historical line only."""

from .financial_store import require
from .history import digest
from .pattern_match import ERRORS, OPERATION, check_original, match
from .precedents import origins, propose

# Exact independent dispositions belong in a separately reviewed policy revision.
# Never read trust anchors from issuer files, a proposal, CLI flags or the local ledger.
from .release_trust import APPROVED


def revision():
    """Pin installed source without including the independent disposition itself."""
    from pathlib import Path

    return digest(
        {
            p.name: p.read_text(encoding="utf8")
            for p in Path(__file__).parent.glob("*.py")
            if p.name != "release_trust.py"
        }
    )


POLICY = "historical-face-only-1"
TRANSITIONS = {
    None: {"discovered"},
    "discovered": {"candidate"},
    "candidate": {"validated"},
    "validated": {"transfer-tested"},
    "transfer-tested": {"approved"},
    "approved": set(),
    "suspended": {"candidate"},
    "superseded": set(),
}


def authorize(packet):
    require(digest(packet) in APPROVED, "independent approval of exact packet required")


def affected(uses, changed):
    return sorted(uid for uid, deps in uses.items() if set(deps).intersection(changed))


def verify_trials(repo, rule, cases, when):
    design, transfer, negative = cases
    require(design["issuer"] != transfer["issuer"], "same issuer")
    require(design["issuer"] == repo.get(rule, when)["note"]["issuer"], "wrong design")
    results = []
    for case in cases:
        result = match(repo, [rule], case, latest=case["mapping"], cutoff=when)
        if case is negative:
            require(
                result["log"][0]["reasons"] == ["separate temporary interest"], "near miss needed"
            )
        else:
            require(result["selected"] == rule, "original or transfer failed")
            check_original(repo.db, case)
        results.append(result)
    return results


def transition(repo, rule, state, when, reason, *, previous=None, trials=()):
    spec = repo.get(rule, when)["note"]
    require(spec["kind"] == "pattern" and spec["detail"]["operation"] == OPERATION, "unknown rule")
    old = repo.get(previous, when)["note"] if previous else None
    prior = old["review"] if old else None
    if old:
        require(old["kind"] == "review" and old["identity"] == rule, "foreign review")
    require(
        state in TRANSITIONS[prior]
        or (prior and prior != "superseded" and state in ("suspended", "superseded")),
        "invalid transition",
    )
    packet = dict(
        rule=rule,
        policy=POLICY,
        operation=OPERATION,
        implementation=revision(),
        scope=spec["detail"],
        previous=previous,
        known=when,
        reason=reason,
    )
    evidence = set(spec["evidence"])
    if state == "validated":
        require(len(trials) == 1 and trials[0]["issuer"] == spec["issuer"], "design required")
        check_original(repo.db, trials[0])
        evidence.add(trials[0]["mapping"])
        packet["design"] = trials[0]
    if state == "transfer-tested":
        require(trials[0] == old["detail"]["design"], "changed design")
        packet["results"] = verify_trials(repo, rule, trials, when)
        packet["cases"] = trials
        evidence.update(case["mapping"] for case in trials)
    if state == "approved":
        packet["cases"] = old["detail"]["cases"]
        verify_trials(repo, rule, packet["cases"], when)
        evidence.update(old["evidence"])
        authorize(packet)
    return repo.save(
        dict(
            spec,
            kind="review",
            identity=rule,
            known=when,
            review=state,
            rationale=reason,
            evidence=sorted(evidence),
            detail=packet,
        ),
        previous=previous,
    )


def attempt(repo, rules, ctx, *, latest, when, before=None):
    """Return an optional reported line. No profile, accounts or forecast mutation."""
    result = match(repo, rules, ctx, latest=latest, cutoff=when)
    rule = result["selected"]
    status = result["disposition"]
    after = before
    heads = list(repo.heads())
    links = [ctx["financial"], ctx["mapping"], ctx["observation"]]
    decision = None
    if rule:
        try:
            candidates = []
            for key in heads:
                # No revoked or unreadable approval can confer authority.
                stub = repo._read(key)["note"]
                if stub["kind"] == "review" and stub["identity"] == rule:
                    candidates.append(key)
            require(len(candidates) == 1, "no unique independent disposition")
            decision = candidates[0]
            review = repo.get(decision, when)["note"]
            require(review["review"] == "approved", "not approved")
            packet = review["detail"]
            require(
                packet["rule"] == rule
                and packet["policy"] == POLICY
                and packet["operation"] == OPERATION
                and packet["implementation"] == revision(),
                "policy change",
            )
            authorize(packet)
            verify_trials(repo, rule, packet["cases"], when)
            require(before is None, "reported or conflicting line")
            links.extend(review["evidence"])
            require(
                set(links[3:]) >= {x["mapping"] for x in packet["cases"]}, "trial evidence omitted"
            )
            issuers = {issuer for _, issuer in origins(repo.db, links[3:], when)}
            require(ctx["issuer"] not in issuers, "prior exposure")
            after = propose(repo.db, ctx, latest)["temporary"]
            status = "applied"
        except ERRORS as exc:
            status = str(exc) if isinstance(exc, ValueError) else "invalid authorization"
    detail = dict(
        when=when,
        context=ctx,
        match=result,
        decision=decision,
        policy=POLICY,
        latest=latest,
        dependencies=links + list(rules) + ([decision] if decision else []),
        before=before,
        after=after,
        status=status,
    )
    # A refusal must remain recordable even when the attempted evidence was revoked.
    from .financial_store import publish
    from .history import encode

    uid = digest(detail)
    target = repo.root / "attempts" / uid
    if target.exists():
        require(target.read_bytes() == encode(detail).encode(), "attempt changed")
    else:
        publish(target, encode(detail).encode())
    return dict(id=uid, **detail)
