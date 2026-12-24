"""Structural invariants from filed annuals. No financial amounts or filing content."""

from pathlib import Path

import pytest

from valuation import bundles


def test_fixed_panel_and_public_reference():
    rows = bundles.panel(Path("examples/panel.csv"))
    assert len(rows) == len(set(rows.values())) == 10
    assert bundles.link(rows["MSFT"], "0001193125-26-323660").endswith(
        "/789019/000119312526323660/0001193125-26-323660-index.htm"
    )


def test_missing_package_no_network(tmp_path):
    requests = bundles.acquire({"MSFT": "0000789019"}, ["2025-12-19", "2026-12-18"], tmp_path)
    assert [r["status"] for r in requests] == ["missing submissions"] * 2


def test_no_anonymous_online_access(tmp_path, monkeypatch):
    monkeypatch.delenv("SEC_USER_AGENT", raising=False)
    with pytest.raises(ValueError, match="SEC_USER_AGENT"):
        bundles.acquire({"MSFT": "0000789019"}, ["2026-12-18"], tmp_path, online=True)
