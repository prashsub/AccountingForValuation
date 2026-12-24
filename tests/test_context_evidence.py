"""Structural checks using the two published Reading filing dates, without financial fixtures."""

from pathlib import Path

import pytest

from valuation.context_evidence import validate_chain, verify
from valuation.inline_inventory import address, key, save_link


def reading():
    reports = [
        dict(
            acc="0000716634-24-000025",
            form="10-Q",
            end="2024-06-30",
            filed="2024-08-14",
            accepted="2024-08-14T16:56:53-04:00",
            available="2024-08-15",
        ),
        dict(
            acc="0000716634-25-000004",
            form="10-Q/A",
            end="2024-06-30",
            filed="2025-03-31",
            accepted="2025-03-31T14:19:30-04:00",
            available="2025-04-01",
        ),
    ]
    return dict(
        symbol="RDI",
        cik="0000716634",
        chain=reports,
        cutoff="2025-04-01",
        status="captured",
        accessions=[r["acc"] for r in reports],
    )


def test_amended_context_requires_eligible_sequence():
    entry = reading()
    validate_chain(entry)
    with pytest.raises(ValueError):
        validate_chain(dict(entry, cutoff="2025-03-31"))
    with pytest.raises(ValueError):
        validate_chain(dict(entry, chain=entry["chain"][1:]))
    with pytest.raises(ValueError):
        validate_chain(dict(entry, accessions=entry["accessions"][::-1]))


def test_absent_inventory_and_replaced_manifest(tmp_path: Path):
    entry = reading()
    assert verify(tmp_path, tmp_path, entry)[0] == "unattempted"
    save_link(tmp_path, entry, [])
    assert verify(tmp_path, tmp_path, entry)[0] == "failed"
    changed = dict(entry, accessions=entry["accessions"][:1], chain=entry["chain"][:1])
    assert address(entry) == address(changed) and key(entry) != key(changed)
    assert verify(tmp_path, tmp_path, changed)[0] == "failed"
    assert verify(tmp_path, tmp_path, dict(entry, cutoff="2024-08-15"))[0] == "unattempted"
