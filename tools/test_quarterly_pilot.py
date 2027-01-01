import pytest
import quarterly_pilot as pilot


def test_pilot_rejects_missing_security_and_duplicates():
    rows = [{"cik": str(n), "cutoff": "2026-12-30", "hurdle": h}
            for n in range(500) for h in (8, 10, 12)]
    pilot.check_panel(rows, ["2026-12-30"])
    for bad in (rows[:-1], rows + rows[:1], rows[:-1] + rows[:1]):
        with pytest.raises(ValueError):
            pilot.check_panel(bad, ["2026-12-30"])


def test_pilot_prevents_changed_history_and_rewind():
    pilot.continuity(["a", "b"], ["a", "b", "c"])
    for bad in (["b"], ["a"], ["a", "c"]):
        with pytest.raises(ValueError):
            pilot.continuity(["a", "b"], bad)


def test_append_is_offline_and_preserves_the_original(tmp_path):
    plan = tmp_path / "plan.json"
    raw = b'{"periods":[{"cutoff":"2026-09-30"}]}'
    plan.write_bytes(raw)
    facts = tmp_path / "facts.zip"
    facts.write_bytes(b"input bytes")
    with pytest.raises(ValueError):
        pilot.append(plan, "2026-09-30", facts)
    candidate = pilot.append(plan, "2026-12-30", facts)
    assert candidate == pilot.append(plan, "2026-12-30", facts)
    assert plan.read_bytes() == raw
    result = pilot.json.loads(candidate.read_bytes())
    assert result["periods"][-1]["facts_sha256"] == pilot.sha(facts)
    assert "files" not in result["periods"][-1]
