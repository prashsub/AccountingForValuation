import json

import pytest

from valuation.ticker_review import main


def test_same_offline_request_preserves_unresolved_results_without_profiles(tmp_path, capsys):
    store = tmp_path / "data"
    provider = tmp_path / "provider.json"
    rights = tmp_path / "rights.json"
    rights.write_text(
        json.dumps({"SEC-EDGAR": dict(local=True, derived=True, terms="https://www.sec.gov/")})
    )
    provider.write_text(
        json.dumps(dict(store=str(store), rights=str(rights), vintage="2026-01-02"))
    )
    file = tmp_path / "queue.txt"
    file.write_text("UNKNOWN\nOTHER")

    def run(*args):
        assert main(["--offline", "--config", str(provider), "--as-of", "2025-12-19", *args]) == 0
        info = json.loads(capsys.readouterr().out)
        assert info["coverage"] == {"valid": 0, "verified": 0}
        folder = store / "reviews" / info["report"]
        data = json.loads((folder / "review.json").read_bytes())
        assert (
            json.loads(
                (folder / "review.html")
                .read_text(encoding="utf8")
                .split('id="data">')[1]
                .split("</script>")[0]
            )
            == data
        )
        return data["rows"]

    single = run("--ticker", "unknown")
    assert single[0]["issues"][0]["reason"] == "missing_original"
    both = run("--list", str(file))
    assert single == both[:1] and both == run("--list", str(file))
    assert not (store / "issuers").exists() and not (store / "requests.jsonl").exists()


def test_no_implicit_download_or_future_override(tmp_path):
    with pytest.raises(SystemExit):
        main(
            ["--ticker", "example", "--as-of", "2025-12-19", "--acquire-filings", "--acquire-price"]
        )
    with pytest.raises(SystemExit):
        main(["--ticker", "../example", "--as-of", "2025-12-19", "--offline"])


def test_batch_references_published_profile_after_all_dates(tmp_path, monkeypatch):
    from valuation import ticker_review as t
    from valuation.financial_store import Archive
    from valuation.history import digest
    from valuation.issuer_profiles import read

    rows = []
    for date in ("2025-12-19", "2026-12-18"):
        rows.append(
            dict(
                input="EXAMPLE",
                cutoff=date,
                catalog=dict(reports=[]),
                verified_issuer=dict(
                    issuer="0000000001", source=digest(date), fields=dict(TradingSymbol="EXAMPLE")
                ),
                gap=t.issue("unsupported", "claim", []),
            )
        )
    monkeypatch.setattr(t, "plan", lambda *a: dict(rows=rows))
    db = Archive(tmp_path, tmp_path / "rights.json")
    result = t.run(db, [], {})
    assert result == t.run(db, [], {})
    assert {x["profile"] for x in result["profiles"]} == {digest(read(tmp_path, "0000000001"))}
