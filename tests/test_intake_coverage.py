"""A downstream symptom must not displace a failed original."""

from valuation.intake_coverage import stop, summarize


def test_conflict_precedes_derived_symptoms():
    row = dict(
        symbol="EXAMPLE", cutoff="2025-12-19", issues=[dict(reason="context", scope="annual")]
    )
    plan = dict(
        input=row["symbol"],
        cutoff=row["cutoff"],
        selection=dict(cover="cover", missing=[]),
        identity={},
        manifest=dict(
            documents=[dict(requested=True, state="conflict", gap=dict(admission="missing cover"))]
        ),
    )
    result = summarize([plan], [row])
    assert result["valid_growth"] == 0 and result["attempts"] == 1
    assert result["first_stops"] == {"admission": 1}
    assert result["rows"][0]["detail"] == "missing cover"
    assert "price" in result["rows"][0]["blocked"]
    plan["manifest"]["documents"][0]["state"] = "verified"
    assert stop(plan, row)[0] == "normalization"
    plan["selection"]["missing"] = ["previous"]
    assert stop(plan, row)[0] == "discovery"


def test_unsupported_claim_and_cover_failure_are_distinct():
    assert stop(dict(gap=dict(reason="unsupported")), dict(issues=[]))[0] == "identity"
    plan = dict(cover=dict(state="missing"), selection=dict(cover="cover", missing=[]))
    assert stop(plan, dict(issues=[]))[0] == "admission"


def test_priced_but_unresolved_inverse_stays_in_denominator():
    plan = dict(
        input="EXAMPLE",
        cutoff="2025-12-19",
        selection=dict(cover="c", missing=[]),
        identity={},
        manifest=dict(documents=[dict(requested=True, state="verified")]),
    )
    row = dict(
        symbol=plan["input"],
        cutoff=plan["cutoff"],
        issues=[],
        statements=dict(status="reconciled"),
        model=dict(anchors=dict(rows=[])),
        market=dict(rows=[]),
    )
    assert summarize([plan], [row])["first_stops"] == {"inversion": 1}
