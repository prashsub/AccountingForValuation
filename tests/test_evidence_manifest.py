import pytest

from valuation.evidence_manifest import build, persist, rank
from valuation.financial_store import Archive
from valuation.history import digest


def test_rank_complete_dependency_sets_and_share_only_the_request():
    needs = [
        ["common", "first"],
        ["common", "later"],
        ["alone"],
        ["common", "first"],
    ]
    ranked = rank(needs)
    assert ranked[0]["positions"] == [0, 3]
    assert ranked[0]["cost"] == 2
    assert ranked[1]["positions"] == [1] and ranked[1]["cost"] == 1
    assert sorted(u for g in ranked for u in g["urls"]) == ["alone", "common", "first", "later"]


def test_no_manifest_admission_without_dated_discovery(tmp_path):
    db = Archive(tmp_path, tmp_path / "rights")
    plan = dict(
        rows=[dict(input="TEST", cutoff="2025-12-19", status="withheld")], schema="intake-1"
    )
    m = build(db, plan)
    assert m["rows"][0]["documents"][0]["state"] == "unknown" and not m["queue"]
    assert persist(db, m) == persist(db, m) == digest(m)
    with pytest.raises(ValueError):
        build(db, plan, dict(rows=[]))


def test_future_report_cannot_enter_even_an_unverified_lead(tmp_path):
    db = Archive(tmp_path, tmp_path / "rights")
    item = dict(
        input="TEST",
        candidate="0000000001",
        cutoff="2025-12-19",
        selection={},
        catalog=dict(reports=[dict(available="2025-12-22")]),
    )
    with pytest.raises(ValueError, match="after cutoff"):
        build(db, dict(schema="intake-1", rows=[item]))


def test_due_status_requires_evidence_at_this_date_and_does_not_fill_a_slot():
    from valuation.evidence_manifest import interim_status

    row = dict(cutoff="2025-12-19", candidate="issuer", selection=dict(cover="cover"))

    class Originals:
        def get(self, ref, at):
            assert (ref, at) == ("original", row["cutoff"])
            return dict(kind="source", data=dict(identity=dict(issuer="issuer")))

    proof = dict(
        issuer="issuer",
        cutoff=row["cutoff"],
        cover="cover",
        approved=True,
        reason="reviewed schedule",
        locator="cover",
        due="2026-01-01",
        source="original",
    )
    entry = interim_status(Originals(), row, proof)
    assert entry["state"] == "not yet due" and not entry["extraction"]
    for edit in (
        dict(approved=False),
        dict(due=row["cutoff"]),
        dict(issuer="other"),
        dict(locator=""),
    ):
        with pytest.raises(ValueError):
            interim_status(Originals(), row, dict(proof, **edit))
