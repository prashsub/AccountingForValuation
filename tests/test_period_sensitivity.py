"""Structural regressions. No estimates or price inputs in these fixtures."""

from valuation import ledger_view


def test_misbound_period_sensitivity_cannot_reach_a_report(monkeypatch):
    from valuation import financial_reader

    ident = dict(symbol="symbol", cutoff="cutoff")
    statement = dict(identity=ident, status="reconciled")
    monkeypatch.setattr(financial_reader, "reopen", lambda *_: statement)

    class Archive:
        def get(self, *_):
            return dict(kind="estimate", parents=["different"], data=dict(value={}))

    row = dict(
        input="symbol", cutoff="cutoff", issues=[], financial="financial", period_check="check"
    )
    shown = ledger_view.view(Archive(), row)
    assert "model" not in shown and "market" not in shown and "period_check" not in shown
    assert shown["issues"][0]["reason"] == "integrity"


def test_period_election_refuses_price_fitting_or_edited_assumptions():
    from valuation.period_sensitivity import PARAMETERS, RATES, elected

    form = dict(
        scope={},
        approved=True,
        reason="Reviewed",
        exclusions="No carry",
        parameters=PARAMETERS,
        hurdles=list(RATES),
    )
    assert elected(form)
    for edit in (
        dict(approved=False),
        dict(reason=" "),
        dict(price=object()),
        dict(hurdles=[]),
        dict(parameters=dict(PARAMETERS, tax="unreviewed")),
    ):
        assert not elected(dict(form, **edit))


def test_period_sensitivity_requires_a_separate_market_free_input():
    import pytest

    from valuation.period_sensitivity import freeze

    for k in ("market", "price", "quote", "forecast", "estimate", "anchors"):
        with pytest.raises(ValueError, match="market or model"):
            freeze(None, {}, None, {k: object()}, None)


def test_current_quarter_declaration_cannot_be_inferred():
    import pytest

    from valuation.period_sensitivity import stable_declarations

    with pytest.raises(ValueError, match="confirm quarterly declarations"):
        stable_declarations(dict(current=dict(quarter=None)))


def test_period_check_is_not_a_quote_target(monkeypatch):
    from valuation import financial_reader
    from valuation.intake_coverage import stop
    from valuation.period_sensitivity import VERSION

    identity = dict(symbol="symbol", cutoff="cutoff")
    s = dict(identity=identity, status="reconciled", accounts=dict(balance_date="period"))
    monkeypatch.setattr(financial_reader, "reopen", lambda *_: s)

    class Archive:
        def get(self, *_):
            return dict(
                kind="report",
                version=VERSION,
                available="cutoff",
                parents=["financial"],
                data=dict(value=dict(schema=VERSION, period="period", identity=identity)),
            )

    row = dict(
        input="symbol", cutoff="cutoff", issues=[], financial="financial", period_check="check"
    )
    shown = ledger_view.view(Archive(), row)
    assert shown["period_check"] == "check"
    assert "model" not in shown and "market" not in shown
    plan = dict(
        identity=identity,
        selection=dict(cover=True, missing=[]),
        manifest=dict(documents=[dict(requested=True, state="verified")]),
    )
    assert stop(plan, shown)[0] == "valuation"
    for item, quote in [(dict(row, estimate="check"), None), (row, dict(comparison="foreign"))]:
        refused = ledger_view.view(Archive(), item, quote)
        assert "sensitivity" not in refused and refused["issues"][0]["reason"] == "integrity"
