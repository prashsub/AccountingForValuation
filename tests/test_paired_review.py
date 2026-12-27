"""Fail closed on unverified originals, replays and amendment decisions."""

import pytest


def test_distinct_content_cannot_be_a_transport_change():
    from valuation.paired_review import same_primary

    assert same_primary(b"original", b"original")
    assert not same_primary(b"original", b"changed")


def test_pair_rejects_same_date_or_different_security():
    from valuation.paired_review import comparable

    row = dict(cutoff="2025-12-19", profile={"security": "a"})
    with pytest.raises(ValueError, match="distinct"):
        comparable(row, row)
    with pytest.raises(ValueError, match="distinct"):
        comparable(row, dict(cutoff="2026-12-18", profile={"security": "other"}))


def test_spaced_corporate_actions_require_review():
    from valuation.paired_review import check_actions

    with pytest.raises(ValueError, match="rights"):
        check_actions([dict(form="8-K", items=" 5.03 ,9.01")])


def test_only_trailing_host_script_path_can_rotate():
    from valuation.paired_review import same_primary

    tail = b'<script type="text/javascript"  src="/assets/alpha"></script></body></html>'
    rotated = tail.replace(b"alpha", b"beta")
    assert same_primary(b"reported" + tail, b"reported" + rotated)
    assert not same_primary(b"reported" + tail, b"revised" + rotated)
    assert not same_primary(tail, rotated.replace(b"></script>", b">changed</script>"))


def test_intervening_governance_item_needs_separate_evidence():
    from valuation.paired_review import boundary_evidence

    with pytest.raises(ValueError, match="unreviewed intervening event"):
        boundary_evidence({}, {"cutoff": "2025-12-19"}, {}, None, None, None)
