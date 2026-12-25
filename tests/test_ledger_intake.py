import pytest

from valuation.ledger_intake import Budget, allowed, documents


@pytest.mark.parametrize(
    "url",
    [
        "http://data.sec.gov/submissions/CIK0000000001.json",
        "https://data.sec.gov.here.invalid/submissions/CIK0000000001.json",
        "https://www.sec.gov/Archives/edgar/data/1/000000000000000000/../x",
        "https://www.sec.gov/anything",
        "https://data.sec.gov/submissions/CIK0000000001.json?redirect",
    ],
)
def test_intake_hosts_are_closed(url):
    with pytest.raises(ValueError):
        allowed(url)


def test_ambiguous_documents_require_distinct_versions():
    assert documents([], {}, []) == []
    with pytest.raises(ValueError):
        documents([], {}, ["../escape"])


def test_denial_blocks_following_requests(tmp_path):
    seen = []

    def deny(url):
        seen.append(url)
        return 403, b"access denied", 0

    request = Budget(tmp_path, 2, transport=deny)
    for _ in range(2):
        with pytest.raises(ValueError):
            request("https://data.sec.gov/submissions/CIK0000000001.json")
    assert len(seen) == 1


def test_budget_backoff_and_restart(tmp_path):
    delays = []
    replies = iter([(503, b"", 0), (200, b"ok", 0)])

    def get(url):
        return next(replies)

    url = "https://data.sec.gov/submissions/CIK0000000001.json"
    assert Budget(tmp_path, 2, transport=get, sleep=delays.append)(url) == b"ok"
    assert delays == [1, 10, 1]
    with pytest.raises(ValueError):
        Budget(tmp_path, 3, transport=get, sleep=delays.append)(url)
    assert url not in (tmp_path / "requests.jsonl").read_text()


def test_discovery_before_request_and_offline_denial(tmp_path):
    from valuation.financial_store import Archive
    from valuation.ledger_intake import Intake

    rights = tmp_path / "rights.json"
    rights.write_text("{}")
    intake = Intake(Archive(tmp_path, rights), lambda url: pytest.fail("unauthorized request"))
    with pytest.raises(ValueError, match="rights"):
        intake.source(
            "https://data.sec.gov/submissions/CIK0000000001.json", {}, "2025-12-19", lambda _: None
        )
    with pytest.raises(ValueError):
        intake.discover(dict(reviewed=False), "DEMO", "2025-12-19", "2024-01-01", "2025-12-20")
