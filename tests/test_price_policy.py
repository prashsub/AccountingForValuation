"""Permission states only. Financial controls use the private receipts."""

import pytest

from valuation.bulk_close import independent, tier


def test_versioned_tiers_fail_closed():
    receipt = {"origin": "filing", "mode": "export"}
    grant = {"reputable": True, "automation": False}
    assert tier([receipt], {"filing": grant}) == "B"
    assert tier([dict(receipt, mode="manual")], {"filing": grant}) == "C"
    for mode in ("automatic", "", None):
        with pytest.raises(ValueError):
            tier([dict(receipt, mode=mode)], {"filing": grant})
    for key in grant:
        with pytest.raises(ValueError):
            tier([receipt], {"filing": {k: v for k, v in grant.items() if k != key}})
    with pytest.raises(ValueError):
        tier([receipt], {"filing": dict(grant, reputable=False)})
    with pytest.raises(ValueError):
        independent([receipt])


def test_manual_copy_cannot_corroborate():
    a = dict(
        origin="filing",
        source="895421",
        locator="https://www.sec.gov/Archives/edgar/data/895421/",
        mode="export",
    )
    b = dict(
        origin="second",
        source="70858",
        locator="https://www.sec.gov/Archives/edgar/data/70858/",
        mode="export",
    )
    grants = dict.fromkeys(["filing", "second"], dict(reputable=True, automation=False))
    assert tier([a, b], grants) == "A"
    for extra in (
        dict(b, mode="manual"),
        dict(b, origin=a["origin"]),
        dict(b, locator=a["locator"] + "?ref=2"),
    ):
        with pytest.raises(ValueError):
            tier([a, extra], grants)
