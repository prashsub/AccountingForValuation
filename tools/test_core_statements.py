"""Structural tests. Full origin checks require the private retained originals."""

from pathlib import Path
from runpy import run_path

import pytest

from valuation.financial_platform import CORE
from valuation.statement_audit import counts, field_status, scope_matches


def test_each_statement_needs_every_required_period_and_field():
    complete = {k: {name: "verified" for name in names} for k, names in CORE.items()}
    slots = ("annual", "prior", "current")
    periods = dict.fromkeys(slots, complete)
    assert all(x["complete"] for x in counts(periods, slots, CORE).values())
    assert not any(x["complete"] for x in counts({"annual": complete}, slots, CORE).values())
    periods["current"] = dict(complete, balance=dict(complete["balance"], liabilities="absent"))
    result = counts(periods, slots, CORE)
    assert result["income"]["complete"] and result["cash"]["complete"]
    assert not result["balance"]["complete"]
    assert result["balance"]["reasons"] == {"absent": 1}


def test_incompatible_reporting_contexts_never_score():
    c = dict(entity="issuer", scope="undimensioned", start="start", end="end", instant=None)
    assert scope_matches(c, "issuer", "start", "end")
    assert not scope_matches(c, "issuer", None, "end")
    for change in (dict(entity="other"), dict(scope="unknown"), dict(end="earlier")):
        assert not scope_matches(dict(c, **change), "issuer", "start", "end")


@pytest.mark.parametrize(
    "reason", ["competing contexts", "standardization unavailable", "no supported fact locator"]
)
def test_reported_line_cannot_clear_a_gap(reason):
    assert field_status({"gap": reason}, None, None, None) == reason
    assert field_status(None, None, None, None) == "absent"


def test_original_and_stored_axes_are_compared_in_their_persisted_form():
    from valuation.statement_audit import same_context

    extracted = dict(axes=[("segment", "axis", "member")])
    stored = dict(axes=[["segment", "axis", "member"]])
    assert same_context(extracted, stored)
    assert not same_context(extracted, dict(axes=[["segment", "axis", "other"]]))
    assert not same_context(extracted, dict(axes=[]))
    assert not same_context(extracted, dict(stored, extra="unreviewed"))


def test_claim_trace_preserves_missing_evidence_and_comparison_direction():
    from valuation.statement_audit import claim_checks

    trace = claim_checks({})
    assert trace["current"]["share_change"]["missing"] == ["current.shares", "annual.shares"]
    assert trace["current"]["book_change"]["difference"] is None
    assert trace["prior"]["book_change"]["missing"] == ["prior.book", "previous.book"]
    assert trace["annual"]["allocation"]["missing"] == ["annual.income", "annual.allocated"]
    assert trace["annual"]["cash_settlement"]["missing"] == ["annual.purchases", "annual.retired"]
    assert "current.paid" in trace["current"]["dividend_payable"]["missing"]
    assert "current.issued" in trace["current"]["outstanding"]["missing"]
    assert "current.minority" in trace["current"]["ownership"]["missing"]


def test_missing_core_field_retains_rejection_locators():
    from valuation.statement_audit import obstacles

    status = {"income": {"tax": "competing contexts", "eps": "verified", "sales": "absent"}}
    mapping = {
        "alternatives": {"tax": [{"key": "a"}, {"key": "b"}]},
        "rejected": {"period": [["sales", "c"]], "units": [["sales", "d"], ["eps", "e"]]},
    }
    result = obstacles(status, mapping)
    assert result["sales"]["rejected"] == {"period": ["c"], "units": ["d"]}
    assert result["tax"]["candidates"] == ["a", "b"]
    assert "eps" not in result


def test_transition_requires_original_year_evidence():
    from valuation.ledger_transform import transition_start

    assert transition_start({"rows": []}, "issuer", "2022-01-01", "2023-03-31") is None


def test_cash_caption_overlap_never_supplies_a_capex_value():
    check = run_path(str(Path(__file__).with_name("check_statement_recovery.py")))
    cash_scope = check["cash_scope"]
    broad = "PaymentsToAcquireProductiveAssets"
    narrow = "PaymentsToAcquirePropertyPlantAndEquipment"
    point = {"amount": object()}
    assert cash_scope({}) == "absent"
    assert cash_scope({broad: point}) == "broader caption only"
    assert cash_scope({narrow: point}) == "property and equipment only"
    assert cash_scope({broad: point, narrow: point}) == "coexisting captions"
    assert cash_scope({broad: point, narrow: {"reason": "ambiguous"}}) == "unresolved"


def test_treasury_diagnostic_requires_all_three_points():
    check = run_path(str(Path(__file__).with_name("check_statement_recovery.py")))
    state = check["share_state"]
    for missing in ("issued", "treasury", "outstanding"):
        points = dict(issued=0, treasury=0, outstanding=0)
        del points[missing]
        assert state(points) == "incomplete"
