"""Structural tests. Real filings and financial agreement are checked privately."""
import pytest

from valuation.filing_statements import check_periods, field_state, read_period
from valuation.bulk_methods import ENGINES, input_status, method_gaps
from valuation.statement_intake import assess


def test_missing_subtotal_never_implies_missing_method_input():
    assert field_state("operating", None, "absent", {"operating"}) == "undisclosed"
    assert field_state("operating", None, "absent", set()) == "missing"
    assert field_state("operating", None, "conflict", {"operating"}) == "conflict"
    assert field_state("book", None, "absent", {"operating"}) == "missing"
    inputs = dict(eps=None, book_per_share=None)
    assert method_gaps(ENGINES["penman"].method, inputs) == ["eps", "book_per_share"]
    assert method_gaps(ENGINES["capitalization"].method, inputs) == ["eps"]


def test_missing_input_and_claim_hold_are_independent():
    inputs = dict(eps=0, book_per_share=None, earnings_hold="claim", book_hold="shares")
    status = input_status(ENGINES["penman"].method, inputs)
    assert status == dict(missing=["book_per_share"], holds=["claim", "shares"], reason="claim")
    assert input_status(ENGINES["capitalization"].method, inputs)["holds"] == ["claim"]
    assert field_state("operating", 0, None, []) == "reported"


def periods():
    def period(form, slot, start, end, available):
        fields = ("sales", "income", "cash_flow", "operating", "book", "shares", "basic")
        lines = [dict(measure=k, standardized=None,
                      state="undisclosed" if k == "operating" else "missing") for k in fields]
        return dict(cik="0000000001", basis="IFRS", accession=slot, start=start, end=end,
                    form=form, available=available, statements={"fields": lines})
    return {
        "annual": period("20-F", "annual", "2025-01-01", "2025-12-31", "2026-03-20"),
        "prior": period("6-K", "prior", "2025-01-01", "2025-09-30", "2025-10-30"),
        "current": period("6-K", "current", "2026-01-01", "2026-09-30", "2026-11-10"),
    }


def test_undisclosed_subtotal_separate_from_required_evidence():
    report = assess(periods(), "2026-12-18")
    assert report["statement_gaps"]["annual.operating"] == "undisclosed"
    assert report["trailing"] == dict(income=None, sales=None, cash_flow=None)
    needs = report["methods"]["penman"]["missing_evidence"]
    assert set(needs["book_per_share"]) == {"current.book", "current.shares"}
    assert "current.operating" not in needs["eps"]
    assert "book_per_share" not in report["methods"]["capitalization"]["missing_evidence"]


@pytest.mark.parametrize("change", [
    dict(start="2026-07-01"), dict(end="2026-06-30"), dict(available="2026-12-19"),
    dict(form="10-Q"), dict(cik="0000000002"), dict(basis="US GAAP"), dict(accession="prior"),
])
def test_refuse_mixed_late_or_noncomparable_interims(change):
    p = periods()
    p["current"].update(change)
    with pytest.raises(ValueError):
        check_periods(p, "2026-12-18")


def test_no_automatic_annual_substitution():
    p = periods()
    del p["current"]
    with pytest.raises(ValueError, match="incomplete"):
        check_periods(p, "2026-12-18")


def test_review_cannot_follow_changed_accession():
    with pytest.raises(ValueError, match="stale"):
        read_period({}, {}, "2026-12-18", {"binding": "different", "reason": "reviewed"})


@pytest.mark.parametrize(("form", "role"), [
    ("10-Q", "EX-13"), ("20-F", "EX-13"), ("6-K", "6-K"), ("10-K", "EX-99.1"),
])
def test_reject_unapproved_role(form, role):
    with pytest.raises(ValueError, match="unsupported filing"):
        read_period(dict(report=dict(form=form), role=role, cik="0000000001",
                         member="a.htm"), {}, "2026-12-18")


@pytest.mark.parametrize("concept", [
    "{https://xbrl.ifrs.org/taxonomy/2025-03-27/ifrs-full}Revenue",
    "{https://xbrl.ifrs.org/taxonomy/2025-03-27/ifrs-full}CashAndCashEquivalents",
    "{https://xbrl.ifrs.org/taxonomy/2025-03-27/ifrs-full}OtherExpense",
    "{http://fasb.org/us-gaap/2025}PaymentsToAcquirePropertyPlantAndEquipment",
    "{https://issuer.example/2025}PurchaseOfPropertyPlantAndEquipmentClassifiedAsInvestingActivities",
])
def test_capex_components_cannot_consume_standard_facts(concept):
    from valuation.filing_statements import _collect

    with pytest.raises(ValueError, match="capex"):
        _collect({"report": {"end": "2025-12-31"}}, {"rows": []}, True,
                 {"capex": {concept: 1}})
