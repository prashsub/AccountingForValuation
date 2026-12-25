"""Permission states only. Financial controls use the private receipts."""

import pytest

from valuation.bulk_close import independent, tier


def test_versioned_tiers_fail_closed():
    grant = {"reputable": True, "automation": False}
    receipt = dict(origin="filing", source="895421", mode="export", rights=grant)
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
    for item in (a, b):
        item["rights"] = grants[item["origin"]]
    assert tier([a, b], grants) == "A"
    for extra in (
        dict(b, mode="manual"),
        dict(b, origin=a["origin"]),
        dict(b, locator=a["locator"] + "?ref=2"),
    ):
        with pytest.raises(ValueError):
            tier([a, extra], grants)


def test_single_observation_still_requires_source_and_origin():
    grant = dict(reputable=True, automation=False)
    for mode in ("export", "manual"):
        receipt = dict(mode=mode, origin="filing", source="895421", rights=grant)
        for key in ("source", "origin"):
            for value in (None, "", "  ", "#fragment", {}, 895421):
                row = dict(receipt, **{key: value})
                with pytest.raises(ValueError):
                    tier([row], {"filing": grant})
            with pytest.raises(ValueError):
                tier([{k: v for k, v in receipt.items() if k != key}], {"filing": grant})


def test_tier_flags_are_explicit_in_both_records():
    grant = dict(reputable=True, automation=False)
    for key in grant:
        for invalid in (int(grant[key]), None):
            bad = dict(grant, **{key: invalid})
            for current, pinned in ((grant, bad), (bad, grant)):
                for mode in ("export", "manual"):
                    receipt = dict(mode=mode, origin="filing", source="895421", rights=pinned)
                    with pytest.raises(ValueError):
                        tier([receipt], {"filing": current})


def test_csv_missing_rows_are_attempts_and_no_silent_overwrite():
    from valuation.bulk_close import csv_export

    header = "symbol,security,date,close,instrument,receipt,reason\n"
    missing = "COST,0000909832:Nasdaq:common,2025-12-19,,,,No permitted export\n"
    export = csv_export(header + missing)
    assert export["attempts"][0]["receipts"] == []
    for raw in (
        header + missing + missing,
        header + missing.replace(",,,,", ",.,,,"),
        header + missing.replace("No permitted export", ""),
        header + missing.rstrip() + ",extra",
        header + missing + missing.replace("COST,", "OTHER,"),
    ):
        with pytest.raises(ValueError):
            csv_export(raw)


def test_tier_summary_excludes_manual_and_conditional_from_full_matches():
    from valuation.research_watch import summary

    rows = [
        dict(
            issuer=s, cutoff="2026-12-18", status="indicative", anchors={}, pricing=dict(tier=grade)
        )
        for s, grade in zip(("MSFT", "UNP", "COST", "CMG"), "ABCD", strict=True)
    ]
    rows[0].update(market=dict(rows=[{}, {}]), raw_quote={})
    rows[1].update(alternatives=[dict(comparison=[{}, {}])], raw_quote={})
    counts = summary(rows)
    assert counts["tiers"] == dict(A=1, B=1, C=1, D=1)
    assert counts["priced"] == counts["conditional"] == 1
    assert counts["growth"] == counts["conditional_growth"] == 0
    assert counts["comparison_refusals"] == 2
