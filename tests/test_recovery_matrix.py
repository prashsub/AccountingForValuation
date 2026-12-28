"""Structural checks on request boundaries and evidence requirements."""

from valuation.recovery_matrix import comparison, disposition, rank


def test_untested_output_cannot_clear_a_skipped_stage():
    q = dict(request={"excluded": ["specialist"]}, stop="excluded", attempted=False)
    row = disposition(q)
    assert row["estimate"] == row["price"] == "untested"
    assert row["first_stop"] == "excluded"
    assert disposition(dict(q, stop="unattempted"))["claim"] == "untested"


def test_absent_evidence_is_not_an_equation():
    result = comparison(
        dict(coefficients={"current.shares": 1}, missing=["current.shares"], difference=None), {}
    )
    assert result["state"] == "missing evidence"
    assert result["residual"] is None and not result["operands"]


def test_rank_distinguishes_a_shared_symptom_from_a_sufficient_repair():
    cases = [
        dict(position=1, gaps=[dict(task="context"), dict(task="context")], requests=[]),
        dict(position=2, gaps=[dict(task="context"), dict(task="admission")], requests=["index"]),
        dict(position=3, gaps=[], requests=[]),
    ]
    first = rank(cases)[0]
    assert first["affected"] == [1, 2] and first["isolated"] == [1]
    assert first["other_tasks"] == ["admission"] and first["known_request_cost"] == 1


def test_missing_period_cannot_be_recovered_by_a_line_repair():
    from valuation.recovery_matrix import statement_opportunities
    from valuation.statement_audit import PERIODS

    def item(n, slots):
        fields = {s: {"balance": {"shares": "absent", "cash": "verified"}} for s in slots}
        return dict(
            position=n,
            statements=dict(fields=fields, summary={"balance": {}}),
            requests=[],
            gaps=[],
        )

    (result,) = statement_opportunities([item(1, PERIODS), item(2, PERIODS[:-1]), item(3, PERIODS)])
    assert result["positions"] == [1, 3] and result["fields"] == ("shares",)
