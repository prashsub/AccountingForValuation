import json

import pytest

from valuation.financial_store import Archive, issue, scope

DAY = "2025-12-19"


def permit(tmp_path):
    path = tmp_path / "rights.json"
    path.write_text(
        json.dumps(
            {
                "public": {
                    "local": True,
                    "derived": True,
                    "terms": "https://www.sec.gov/privacy.htm",
                    "automation": False,
                }
            }
        )
    )
    return Archive(tmp_path / "trial", path), path


def test_permission_overrides_vintage_and_content(tmp_path):
    db, path = permit(tmp_path)
    source = db.retain(
        "public",
        "https://www.sec.gov/privacy.htm",
        b"original",
        DAY,
        "2025-12-20T01:00:00+00:00",
        {"role": "reference"},
    )
    revised = db.retain(
        "public",
        "https://www.sec.gov/privacy.htm",
        b"revision",
        "2026-01-01",
        "2026-01-02T01:00:00+00:00",
        {"role": "reference"},
        prior=source,
    )
    assert source != revised
    first = db.put("observation", DAY, [source], {"field": "missing"}, "parse-1")
    second = db.put("observation", "2026-01-01", [revised], {"field": "missing"}, "parse-2")
    assert db.get(first, DAY)["version"] == "parse-1"
    with pytest.raises(ValueError):
        db.get(second, DAY)
    grants = path.read_bytes()
    path.write_text("{}")
    with pytest.raises(ValueError):
        db.get(first, DAY)
    path.write_bytes(grants)
    assert db.raw(source, DAY) == b"original"
    db.path("record", first).write_text("{}")
    with pytest.raises(ValueError):
        db.get(first, DAY)


def test_distinct_gap_and_same_claim_boundaries():
    missing = issue("missing_original", "primary", [])
    restricted = issue("rights", "primary", [])
    assert missing["stage"] == restricted["stage"] and missing["reason"] != restricted["reason"]
    assert missing["next"] != restricted["next"]
    a = dict(
        issuer="0000000001",
        venue="NYSE",
        claim="common",
        instrument="share",
        since=DAY,
        through=DAY,
        reviewed=True,
        aliases=["DEMO"],
        source="review",
    )
    assert (
        scope(a, "DEMO", DAY)["security"]
        != scope(dict(a, claim="preferred"), "DEMO", DAY)["security"]
    )
    with pytest.raises(ValueError):
        scope(a, "DEMO", "2025-12-18")


def test_stage_keys_and_rollback(tmp_path):
    archive, path = permit(tmp_path)

    def retain(part):
        return archive.retain(
            "public",
            "https://www.sec.gov/privacy.htm",
            part,
            DAY,
            "2025-12-20T01:00:00+00:00",
            {"role": "reference"},
        )

    a, b = retain(b"original"), retain(b"attachment")

    def version(tag, inputs):
        return archive.derive(
            "observation", DAY, inputs, tag, {}, lambda rows: [r["data"]["sha256"] for r in rows]
        )[0]

    original = version("one", [a, b])
    assert original != version("one", [b, a])
    assert original != version("two", [a, b])
    assert original == version("one", [a, b])
    assert archive.activity[-1][0] == "hit"
    with pytest.raises(ValueError):
        archive.put("estimate", DAY, [original], {}, "unreconciled")
    path.write_text("{}")
    with pytest.raises(ValueError):
        version("one", [a, b])


def test_component_replay_reuses_output_bound_id_and_checks_inputs(tmp_path):
    from valuation.history import digest

    db, rights = permit(tmp_path)
    source = db.retain(
        "public",
        "https://www.sec.gov/privacy.htm",
        b"original",
        DAY,
        "2025-12-20T01:00:00+00:00",
        {"role": "reference"},
    )
    observed = db.put("observation", DAY, [source], {}, "reader")
    args = ("financial", DAY, [observed], "component-1")
    value = {"status": "partial"}
    legacy = db.derive(*args, ["scope", digest(value)], lambda _: value)
    calls = []

    def read(scope):
        return db.derive(*args, [scope], lambda _: calls.append(scope) or value, bind_output=True)

    assert read("scope") == read("scope") == legacy
    assert calls == ["scope"]
    other = read("changed")
    assert other != legacy and calls == ["scope", "changed"]
    index = db.path("index", digest(["output-bound", *args, ["scope"]]))
    index.write_text(other[0])
    with pytest.raises(ValueError, match="index mismatch"):
        read("scope")
    index.write_text(legacy[0])
    rights.write_text("{}")
    with pytest.raises(ValueError, match="rights"):
        read("scope")
