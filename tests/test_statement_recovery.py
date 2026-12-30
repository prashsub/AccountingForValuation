"""Structural guards for retained original statement decisions."""

import pytest


def test_independent_lines_survive_a_balance_failure():
    from valuation.ledger_transform import isolated_lines

    sales = object()
    cash = object()
    values, issues = isolated_lines(
        dict(sales=sales, cash_flow=cash, book=object(), assets=object())
    )
    assert issues == ["missing liabilities"]
    assert values["sales"] is sales and values["cash_flow"] is cash
    assert "parent" not in values and "liabilities" not in values


def test_differing_contexts_must_not_be_treated_as_rounding():
    from valuation.ledger_profiles import consistent

    a = dict(concept="Revenue", start="start", end="end", unit="USD")
    for field in a:
        with pytest.raises(ValueError, match="basis"):
            consistent([a, dict(a, **{field: "changed"})])


def test_spanning_decision_limited_to_reverified_patterns():
    from valuation.assistance import review_end

    through = "2026-12-18"
    form = dict(through=through)
    assert review_end("reported-precision-1", "2025-12-19", form) == through
    with pytest.raises(ValueError):
        review_end("employee-plan", "2025-12-19", form)


def test_recast_requires_disclosed_conversion_and_bound_opening():
    from valuation.retirement_columns import recast

    marker = object()
    before = dict(shares=marker, common=marker)
    recast(before, before, None, [])
    for name in before:
        with pytest.raises(ValueError, match="opening basis"):
            recast(before, dict(before, **{name: object()}), None, [])


def test_award_and_split_cannot_be_inferred_from_changes():
    from valuation.retirement_columns import additional_credit, split

    empty = dict(rows=[])
    assert split(empty, "", "", "issuer") is None
    with pytest.raises(ValueError, match="award reference"):
        additional_credit(None, empty, "unknown")


def test_historical_confirmation_cannot_grant_an_anchor(monkeypatch):
    from valuation import financial_reader, ledger_penman
    from valuation.retirement_columns import MODE

    day = "2025-12-19"
    snapshot = dict(identity=dict(cutoff=day, listing={}), accounts=dict(presentation=MODE))
    monkeypatch.setattr(financial_reader, "reopen", lambda *_: snapshot)
    monkeypatch.setattr(ledger_penman, "operating_gap", lambda *_: None)
    with pytest.raises(ledger_penman.UnsupportedClaim, match="Statement date only"):
        ledger_penman.freeze(None, None, day, {})


def test_common_column_rejects_competing_members_and_unapproved_scope():
    from valuation.retirement_columns import MODE
    from valuation.statement_audit import common_column

    prefix = "{http://fasb.org/us-gaap/2025}"
    view = dict(
        identity=dict(issuer="issuer"), status="reconciled", decisions=[dict(treatment=MODE)]
    )
    fact = dict(concept=prefix + "CommonStockSharesOutstanding")
    ctx = dict(
        scope="dimensional",
        entity="issuer",
        instant="end",
        start=None,
        end=None,
        axes=[["segment", prefix + "StatementEquityComponentsAxis", prefix + "CommonStockMember"]],
    )
    assert common_column(view, "shares", fact, ctx, "end")
    assert not common_column(view, "shares", fact, dict(ctx, axes=ctx["axes"] * 2), "end")
    assert not common_column(view, "shares", fact, ctx, "different")
    assert not common_column(dict(view, decisions=[]), "shares", fact, ctx, "end")
    assert not common_column(dict(view, status="partial"), "shares", fact, ctx, "end")
    assert not common_column(view, "issued", fact, ctx, "end")


def test_multiple_venues_never_select_a_listing_by_order():
    from valuation.filing_selection import common_among_notes

    matches = [(venue, dict(SecurityExchangeName=venue)) for venue in ("A", "B")]
    with pytest.raises(ValueError, match="unconfirmed symbol"):
        common_among_notes(None, {}, matches, "", "")


def test_conflict_diagnostic_refuses_mixed_bases_and_missing_precision():
    from valuation.statement_audit import conflict_ranges

    row = dict(concept="reported", unit="u", context="a", key="first", decimals=None, value="1254")
    other = dict(row, key="second", context="b")
    inv = dict(rows=[row, other], contexts={"a": {}, "b": {}}, units={"u": ["USD"]})
    mapped = dict(conflicts=["line"], alternatives={"line": [{"ordinal": 0}, {"ordinal": 1}]})

    def inspect():
        return conflict_ranges(inv, mapped)["line"]

    original = dict(keys=["first", "second"], relation="unknown precision")
    assert inspect() == original
    inv["contexts"]["b"] = {"axes": ["other class"]}
    assert inspect()["relation"] == "different basis"
    inv["contexts"]["b"] = {}
    assert inspect() == original
    other["key"] = row["key"]
    with pytest.raises(ValueError, match="duplicate"):
        inspect()


def test_presentation_does_not_plug_absent_share_counts():
    from valuation.statement_audit import presentation_checks

    result = presentation_checks({"rows": []}, "issuer", {})
    assert result == {"captions": {}, "outstanding_difference": None}
