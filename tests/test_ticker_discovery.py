"""Directory associations are only leads. No financial amounts are simulated."""

import json

import pytest

from valuation.financial_store import Archive
from valuation.ledger_transport import Budget, allowed
from valuation.ticker_discovery import DIRECTORY, lookup, plan


def provider(tmp_path):
    rights = tmp_path / "grant.json"
    rights.write_text(
        json.dumps(
            {
                "SEC-EDGAR": dict(
                    local=True, derived=True, automation=True, terms="https://www.sec.gov/"
                )
            }
        )
    )
    return Archive(tmp_path, rights)


def test_directory_cannot_promote_reused_alias_or_ambiguous_claim(tmp_path):
    db = provider(tmp_path)
    allowed(DIRECTORY)
    with pytest.raises(ValueError):
        allowed(DIRECTORY + "?tickers=ONE")
    body = json.dumps(
        dict(
            fields=["cik", "name", "ticker", "exchange"],
            data=[
                [1, "Sample", "OLD", "NYSE"],
                [2, "Next", "OLD", "NYSE"],
                [1, "Sample", "NEW", "NYSE"],
            ],
        )
    ).encode()

    def transfer(url):
        assert url == DIRECTORY
        return 200, body, 0

    budget = Budget(tmp_path, 4, transport=transfer, sleep=lambda _: None)
    result = plan(db, [("old", "2025-11-30")], dict(vintage="2026-01-01"), budget)
    (row,) = result["rows"]
    assert row["gap"]["reason"] == "alias" and "identity" not in row and len(row["candidates"]) == 2
    assert budget.calls == 1
    assert plan(db, [("old", "2025-11-30")], dict(vintage="2026-01-01")) == result


def test_rename_and_reuse_require_cover_even_with_historical_leads():
    leads = [
        dict(aliases=["OLD"], issuer="0000000001", since="2024-01-01", through="2024-12-31"),
        dict(aliases=["NEW"], issuer="0000000001", since="2025-01-01", through="2025-12-31"),
        dict(aliases=["OLD"], issuer="0000000002", since="2025-01-01", through="2025-12-31"),
    ]
    assert lookup(leads, "OLD", "2024-12-31") == ["0000000001"]
    assert lookup(leads, "OLD", "2025-01-01") == ["0000000002"]
    assert lookup(leads, "NEW", "2025-01-01") == ["0000000001"]
    assert lookup(leads, "NEW", "2024-12-31") == []


def test_interrupted_directory_is_resumable_and_missing_original_is_withheld(tmp_path):
    db = provider(tmp_path)
    cfg = dict(vintage="2025-11-30")
    query = [("EXAMPLE", "2025-11-30")]

    def fail(url):
        raise OSError()

    first = plan(db, query, cfg, Budget(tmp_path, 4, transport=fail, sleep=lambda _: None))
    assert first["rows"][0]["gap"]["reason"] == "transfer"

    def recover(url):
        if url == DIRECTORY:
            return (
                200,
                json.dumps(
                    dict(
                        fields=["cik", "name", "ticker", "exchange"],
                        data=[[1, "Sample", "EXAMPLE", "NYSE"]],
                    )
                ).encode(),
                0,
            )
        raise OSError()

    plan(db, query, cfg, Budget(tmp_path, 4, transport=recover, sleep=lambda _: None))
    pending = plan(db, query, cfg)
    assert pending["rows"][0]["gap"]["reason"] == "missing_original"
    assert "identity" not in pending["rows"][0]
    assert len(list((tmp_path / "plans").glob("*.json"))) >= 2
    assert len(list((tmp_path / "requests").glob("*.json"))) == 1
    db.rights.write_text("{}")
    assert plan(db, query, cfg)["rows"][0]["gap"]["reason"] == "rights"
    with pytest.raises(ValueError):
        plan(db, [("EXAMPLE", "2026-01-01")], cfg)
