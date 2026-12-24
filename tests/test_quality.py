"""Reported annual after-tax reconciliation, not a quarterly forecast."""

from decimal import Decimal as D

import pytest

from valuation.quality import challenge, millions


def test_signed_annual_adjustment_reversal():
    doc = dict(
        normalization=dict(scope_id="annual"),
        security_id="common",
        end="2026-06-30",
        valid_from="2026-12-18",
    )
    delta = millions(["net of tax", "(4,963", ")"])
    assert delta == -4963000000
    result = challenge(
        doc,
        dict(reported=133749000000, adjustment=delta, source="0001193125-26-323660"),
        D(7427000000),
    )
    assert D(result["restored"]) == D(133749) / 7427
    assert D(result["per_ending_share"]) == D(128786) / 7427
    assert len(set(result["ids"])) == 2


def test_incomplete_adjustment_sign():
    with pytest.raises(ValueError):
        millions(["net of tax", "(4,963"])
