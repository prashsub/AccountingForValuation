"""Read-only necessary conditions for the installed one-year review, never approval."""

from .financial_store import require

# Each edge points upstream. Presence means independently verified, not merely non-null.
GRAPH = {
    "ownership": ("identity", "ordinary", "class_rights", "allocation"),
    "common_book": ("ownership", "book"),
    "common_income": ("ownership", "earnings"),
    "capital": ("financing", "events", "distributions"),
    "denominator": ("ownership", "units", "capital"),
    "charge": ("common_book", "hurdle"),
    "forward": ("common_income", "normalization", "capital", "assumptions"),
    "residual": ("forward", "charge"),
    "level": ("common_book", "residual", "hurdle"),
    "release": ("statement_proof", "share_checks", "source_rights", "basis_review"),
    "anchor": ("level", "release", "denominator", "payout"),
    "per_share": ("anchor", "carry", "entitlement"),
    "matched": ("per_share", "close", "price_rights", "session_basis"),
    "inversion": ("matched", "convergence", "reprice"),
    "funding": ("inversion", "incremental_returns"),
    "duration": ("inversion", "growth_paths"),
    "sustainability": ("funding", "duration", "comparable_history"),
    "settlement_trace": ("settlement", "award_detail"),
    "column_trace": ("opening", "closing", "movement_review"),
}
LEAVES = frozenset(item for deps in GRAPH.values() for item in deps if item not in GRAPH)


def evaluate(verified):
    """Missing sets, not predictions. An empty list does not certify a result."""
    verified = set(verified)
    require(verified <= LEAVES, "unknown check")
    missing = {name: {name} - verified for name in LEAVES}
    for node, deps in GRAPH.items():
        missing[node] = set().union(*(missing[d] for d in deps))
    return {node: sorted(missing[node]) for node in GRAPH}


def experiment(verified, remove):
    original = frozenset(verified)
    require(set(remove) <= original, "cannot withdraw absent evidence")
    initial = evaluate(original)

    def changed(keys):
        state = evaluate(original.difference(keys))
        return {k: v for k, v in state.items() if v != initial[k]}

    return dict(
        single={item: changed([item]) for item in sorted(remove)},
        joint=changed(remove),
        restored=evaluate(original.difference(remove).union(remove)) == initial,
    )


def quarter(opening, movements, closing):
    """Displayed arithmetic only. Preserve dashes, even when other sources show zero."""
    require(all(x is None or type(x) is int for x in [opening, *movements, closing]), "units")
    missing = [k for k, v in (("opening", opening), ("closing", closing)) if v is None]
    residual = None if missing else closing - opening - sum(x for x in movements if x is not None)
    return dict(
        state="unmeasured" if missing else ("difference" if residual else "display ties"),
        missing=missing,
        unquantified=[i for i, x in enumerate(movements) if x is None],
        residual=residual,
    )
