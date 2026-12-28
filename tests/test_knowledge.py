import json

import pytest

from valuation.financial_store import Archive
from valuation.knowledge import Knowledge

DAY = "2025-12-19"


@pytest.fixture
def store(tmp_path):
    rights = tmp_path / "rights.json"
    rights.write_text(
        json.dumps({"local": dict(local=True, derived=True, terms="https://example.org")})
    )
    db = Archive(tmp_path / "private", rights)
    key = db.retain("local", "https://example.org/filing", b"original", DAY, DAY + "T00:00:00Z", {})
    return Knowledge(db), key


def note(key):
    return dict(
        kind="counterexample",
        identity="class review",
        issuer="local",
        known=DAY,
        since=DAY,
        through=DAY,
        evidence=[key],
        rationale="wrong class",
        exclusions="other claims",
        invalidate="amendment",
        rollback="withdraw",
        alternatives=["abstain"],
        impact="withheld",
        review="rejected",
        detail={},
    )


def test_restart_supersession_and_rights(store):
    repo, key = store
    first = repo.save(note(key))
    repo = Knowledge(repo.db)
    assert repo.save(note(key)) == first
    second = repo.save(dict(note(key), rationale="additional conflict"), previous=first)
    assert repo.get(second, DAY)["previous"] == first
    assert repo.get(first, DAY)["version"] == 1
    repo.restore(first, DAY)
    assert list(repo.heads()) == [first]
    with pytest.raises(ValueError):
        repo.get(first, "2024-12-31")
    repo.db.rights.write_text("{}")
    with pytest.raises(ValueError):
        repo.get(first, DAY)


def test_inert_profile_metadata_and_tampering(store):
    repo, key = store
    saved = repo.save(note(key))
    with pytest.raises(ValueError):
        repo.save(dict(note(key), command="unexpected"))
    with pytest.raises(ValueError):
        repo.save(dict(note(key), impact="changed"))
    path = repo.root / "objects" / saved
    path.write_text("{}")
    with pytest.raises(ValueError):
        repo.get(saved, DAY)
