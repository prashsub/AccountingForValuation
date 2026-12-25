"""Structural onboarding checks without invented financial records."""

import pytest


def test_no_evidence_is_never_a_retained_match():
    from valuation.ledger_profiles import signature

    with pytest.raises(ValueError):
        signature(dict(equity_columns=[], reported={}, conflicts=[]))


def test_unchanged_profile_is_not_counted_as_new(tmp_path):
    from valuation.ledger_profiles import actions

    assert actions(tmp_path, []) == dict(first=[], reused=[])
    assert actions(tmp_path, ["first", "first"]) == dict(first=["first"], reused=[])
    assert actions(tmp_path, ["first", "later"]) == dict(first=["later"], reused=["first"])


def test_study_cannot_request_network(tmp_path):
    from valuation.ledger_cli import main

    f = tmp_path / "config.json"
    f.write_text("{}")
    with pytest.raises(SystemExit):
        main(["study", "--acquire", "--store", str(tmp_path), "--config", str(f)])
