"""Inventory and report must enforce the same estimate graph."""

import pytest

from valuation.financial_inventory import estimate_parents


def test_inventory_requires_bound_judgment_and_exact_basis():
    class Ledger:
        def get(self, key, at):
            assert (key, at) == ("decision", "cutoff")
            return {"kind": "decision", "data": {"value": decision}}

    decision = {"scope": {"basis": {"financial": "statement"}}}
    model = {"judgment": "decision", "assumptions": {"decision": decision}}
    assert estimate_parents(Ledger(), "statement", "cutoff", model) == ["decision", "statement"]
    assert estimate_parents(Ledger(), "statement", "cutoff", {}) == ["statement"]
    with pytest.raises(ValueError):
        estimate_parents(Ledger(), "other", "cutoff", model)
    with pytest.raises(ValueError):
        estimate_parents(Ledger(), "statement", "cutoff", dict(model, assumptions={"decision": {}}))
