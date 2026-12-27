"""Structural document selection, without any mock financial observations."""

import pytest


def doc(form, end, acc, day=None):
    return dict(form=form, end=end, acc=acc, available=day or end)


def test_calendar_comparative_and_prior_cutoff():
    from valuation.filing_selection import select

    annual = [doc("10-K", f"{year}-12-31", str(year)) for year in range(2021, 2025)]
    items = annual + [
        doc("10-Q", "2024-09-30", "previous"),
        doc("10-Q", "2025-06-30", "different"),
        doc("10-Q", "2025-09-30", "latest", "2025-11-01"),
        doc("8-K", "2025-11-10", "post"),
        doc("10-Q/A", "2025-09-30", "revision", "2025-12-01"),
    ]
    plan = select(items, "2025-11-30")
    assert plan["roles"]["prior"] == "previous"
    assert plan["cover"] == "latest"
    assert set(plan["required"]) == {"latest", "previous", "post", "2024", "2023", "2022"}
    assert "revision" in select(items, "2025-12-31")["required"]
    assert "revision" in plan["rejected"]
    assert not plan["missing"]


def test_no_annual_or_duplicate_quarters_are_not_ready():
    from valuation.filing_selection import select

    assert select([], "2025-11-30")["missing"]
    with pytest.raises(ValueError):
        select([doc("10-Q", "2025-09-30", key) for key in ["a", "b"]], "2025-11-30")


def test_only_correlated_cover_claims():
    from valuation.filing_selection import listing

    def field(name, text, context="c"):
        return f'<ix:nonNumeric name="d:{name}" contextRef="{context}">{text}</ix:nonNumeric>'

    def body(symbol="EXAMPLE", context="c", extra=""):
        return (
            """<html xmlns:d="http://xbrl.sec.gov/dei/2025" xmlns:ix="http://www.xbrl.org/2013/inlineXBRL"
        xmlns:x="http://www.xbrl.org/2003/instance"><x:context id="c"><x:entity>
        <x:identifier scheme="http://www.sec.gov/CIK">0000000001</x:identifier></x:entity>
        <x:period><x:startDate>2025-01-01</x:startDate><x:endDate>2025-09-30</x:endDate></x:period></x:context>"""
            + field("TradingSymbol", symbol)
            + field("SecurityExchangeName", "NYSE", context)
            + field("Security12bTitle", "Common stock")
            + extra
            + "</html>"
        ).encode()

    def bind(raw):
        return listing(raw, "EXAMPLE", "0000000001", "2025-09-30", "2025-11-30", "receipt")

    assert bind(body())["claim"] == "common"
    for title, venue in (
        (b"The Nasdaq Global Select Market", "Nasdaq"),
        (b"The Nasdaq Stock Market", "Nasdaq"),
        (b"The New York Stock Exchange", "NYSE"),
    ):
        assert bind(body().replace(b"NYSE", title))["venue"] == venue
        with pytest.raises(ValueError):
            bind(body().replace(b"NYSE", title + b" Europe"))
    for raw in [
        body("OTHER"),
        body(context="other"),
        body(extra=field("SecurityExchangeName", "Nasdaq")),
        body().replace(b"0000000001", b"0000000002"),
        body().replace(b"Common stock", b"Preferred stock"),
    ]:
        with pytest.raises(ValueError):
            bind(raw)


def test_expected_archive_cannot_disappear():
    from valuation.ledger_intake import required_pages

    item = dict(
        name="CIK0000000001-submissions-001.json",
        filingFrom="2020-01-01",
        filingTo="2024-02-01",
        filingCount=1,
    )
    assert required_pages([item], "2024-01-01", "2025-12-19") == [item]
    assert required_pages([item], "2024-03-01", "2025-12-19") == []
    with pytest.raises(ValueError):
        required_pages([item, item], "2020-01-01", "2025-12-19")
    with pytest.raises(ValueError):
        required_pages([dict(item, filingTo="2019-01-01")], "2020-01-01", "2025-12-19")


def test_no_repeated_bad_transfer_and_preserve_request_reserve(tmp_path):
    from valuation.ledger_transport import Budget

    calls = []

    def transfer(url):
        calls.append(url)
        return 200, b"invalid", 0

    req = Budget(tmp_path, 2, transport=transfer, sleep=lambda n: None)
    req.reserve = 1
    url = "https://data.sec.gov/submissions/CIK0000000001.json"
    assert req(url) == b"invalid"
    with pytest.raises(ValueError):
        req(url)
    with pytest.raises(ValueError):
        req(url.replace("1.json", "2.json"))
    assert calls == [url]
    normal = Budget(tmp_path, 99, transport=transfer, sleep=lambda n: None)
    assert normal.limit == 2
    normal(url)
    with pytest.raises(ValueError):
        normal(url.replace("1.json", "2.json"))
