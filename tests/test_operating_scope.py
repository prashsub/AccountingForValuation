"""Exercise the model boundary with listing metadata only."""

import pytest

from valuation.ledger_penman import freeze
from valuation.ledger_view import view

DAY = "2025-12-19"
ORDINARY = dict(instrument="share", claim="common", venue="NYSE")


@pytest.mark.parametrize(
    "changes,reason",
    [
        (dict(classification=dict(route="bank")), "regulatory"),
        (dict(classification=dict(route="holding / look-through")), "subsidiary"),
        (dict(ordinary_per_receipt="unverified"), "depositary"),
        (dict(instrument="receipt"), "depositary"),
        (dict(reporting_currency="EUR"), "FX"),
        (dict(trading_currency="JPY"), "FX"),
        (dict(standard="IFRS"), "standard"),
        (dict(claim="class A"), "voting"),
        (dict(classification=dict(claim="Class B")), "voting"),
    ],
)
def test_unsupported_claim_cannot_reuse_estimate(monkeypatch, changes, reason):
    from valuation import financial_reader

    statement = dict(
        identity=dict(symbol="DEMO", cutoff=DAY, listing=ORDINARY | changes),
        accounts={},
        status="reconciled",
    )
    monkeypatch.setattr(financial_reader, "reopen", lambda *_: statement)
    with pytest.raises(ValueError, match=reason):
        freeze(None, "prior", DAY, {})
    from valuation.close_sources import compatible

    with pytest.raises(ValueError, match=reason):
        compatible(statement, {}, "", "DEMO", DAY)
    row = dict(input="DEMO", cutoff=DAY, issues=[], financial="prior", estimate="old")
    result = view(None, row)
    assert result["statements"] == statement and "model" not in result
    assert reason in result["issues"][0]["scope"]


def test_profile_restriction_survives_accounts_to_freeze(monkeypatch):
    from valuation import ledger_repository
    from valuation.ledger_penman import batch

    identity = dict(issuer="issuer", symbol="DEMO", cutoff=DAY, listing=ORDINARY)
    row = dict(input="DEMO", cutoff=DAY, manifest={}, lead=dict(identity=identity))
    monkeypatch.setattr(
        ledger_repository, "snapshot", lambda *_: ("verified", dict(status="reconciled", issues=[]))
    )
    options = dict(profiles={"issuer": dict(classification=dict(route="bank"))})
    result = ledger_repository.materialize(None, dict(schema="intake-1", rows=[row]), options)
    (item,) = batch(None, result, {})["rows"]
    assert item["financial"] == "verified" and item["status"] == "withheld"
    assert "regulatory" in item["issues"][0]["scope"]
    assert "estimate" not in item


def test_new_restriction_precedes_cached_policy(monkeypatch):
    from valuation import financial_reader
    from valuation.ledger_penman import batch

    identity = dict(issuer="issuer", symbol="DEMO", cutoff=DAY, listing=ORDINARY)
    monkeypatch.setattr(financial_reader, "reopen", lambda *_: dict(identity=identity, accounts={}))
    row = dict(input="DEMO", cutoff=DAY, status="reconciled", financial="verified", issues=[])
    options = dict(
        assumptions={"verified": {}}, profiles={"issuer": dict(classification=dict(route="bank"))}
    )
    (result,) = batch(None, dict(schema="accounts-1", rows=[row]), options)["rows"]
    assert result["status"] == "withheld" and "regulatory" in result["issues"][0]["scope"]
    assert "estimate" not in result
