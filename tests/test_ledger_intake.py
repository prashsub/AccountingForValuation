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


def cover(form, cik="0000000001", end="2025-12-19", context_cik="0000000001"):
    # Structural cover only. No financial observations.
    return f"""<html xmlns="http://www.w3.org/1999/xhtml"
      xmlns:x="http://www.xbrl.org/2003/instance"
      xmlns:ix="http://www.xbrl.org/2013/inlineXBRL"
      xmlns:dei="http://xbrl.sec.gov/dei/2025"><body>
      <x:context id="c"><x:entity><x:identifier scheme="http://www.sec.gov/CIK">{context_cik}</x:identifier></x:entity>
      <x:period><x:startDate>{end}</x:startDate><x:endDate>{end}</x:endDate></x:period></x:context>
      <ix:nonNumeric name="dei:EntityCentralIndexKey" contextRef="c">{cik}</ix:nonNumeric>
      <ix:nonNumeric name="dei:DocumentType" contextRef="c">{form}</ix:nonNumeric>
      <ix:nonNumeric name="dei:DocumentPeriodEndDate" contextRef="c">{end}</ix:nonNumeric>
    </body></html>""".encode()


@pytest.mark.parametrize("form", ["8-K", "8-K/A", "10-K/A", "10-Q/A", "10-K", "10-Q"])
def test_primary_cover_cannot_be_substituted(form):
    from valuation.ledger_intake import validate_primary

    doc = dict(form=form, end="2025-12-19")
    cik = "0000000001"
    validate_primary(cover(form), doc, cik)
    for bad in (
        cover("10-K" if form != "10-K" else "8-K/A"),
        cover(form.removesuffix("/A") if form.endswith("/A") else form + "/A"),
        cover(form, cik="0000000002"),
        cover(form, context_cik="0000000002"),
        cover(form, end="2025-12-18"),
        cover(form).replace(b"sec.gov/dei/", b"invalid/dei/"),
        cover(form).replace(b'contextRef="c"', b'contextRef="missing"'),
        b"<html></html>",
    ):
        with pytest.raises(ValueError):
            validate_primary(bad, doc, cik)


@pytest.mark.parametrize(
    ("namespace", "display"),
    [
        ("2021q4", "2025-12-03"),
        ("2025", "December 03, 2025"),
        ("2025", "DECEMBER\u00a03, 2025"),
    ],
)
def test_primary_cover_equivalent_period_displays(namespace, display):
    from valuation.ledger_intake import validate_primary

    doc = dict(form="8-K", end="2025-12-03")
    cik = "0000000001"
    raw = cover(doc["form"], end=doc["end"]).replace(b"dei/2025", f"dei/{namespace}".encode())
    raw = raw.replace(b"2025-12-03</ix:", display.encode() + b"</ix:")
    validate_primary(raw, doc, cik)
    for bad in (
        raw.replace(display.encode() + b"</ix:", b"December 04, 2025</ix:"),
        raw.replace(display.encode() + b"</ix:", b"December 003, 2025</ix:"),
        raw.replace(display.encode() + b"</ix:", b"Dec 03, 2025</ix:"),
        raw.replace(b"8-K", b"8-k"),
        raw.replace(f"dei/{namespace}".encode(), b"dei/2021q5"),
        raw.replace(f"dei/{namespace}".encode(), b"dei/2021q4/other"),
    ):
        with pytest.raises(ValueError):
            validate_primary(bad, doc, cik)


@pytest.mark.parametrize("uppercase", [False, True])
def test_indexed_exhibit_delivery_script_inside_sec_envelope(uppercase):
    from valuation.ledger_admission import check_member

    path = "/Archives/edgar/data/1/000000000125000001/release.htm"
    url = "https://www.sec.gov" + path
    header = b"<DOCUMENT>\n<TYPE>EX-99.1\n<SEQUENCE>2\n<FILENAME>release.htm\n<DESCRIPTION>EX-99.1\n<TEXT>\n"
    html = b"<HTML><BODY></BODY>\n</HTML>" if uppercase else b"<html><body></body></html>"
    body = header + html + b"\n</TEXT>\n</DOCUMENT>\n"
    index = f'<tr><td>2</td><td>release</td><td><a href="{path}">release.htm</a></td><td>EX-99.1</td><td>{len(body)}</td></tr>'.encode()
    script = b'<script type="text/javascript"  src="/assets/a"></script>'
    end = b"</BODY>" if uppercase else b"</body>"
    delivered = body.replace(end, script + end)
    check_member(index, url, delivered, "EX-99.1")
    for bad in (
        delivered.replace(b"release.htm", b"another.htm"),
        delivered.replace(b"EX-99.1", b"EX-99.2", 1),
        delivered.replace(b"</TEXT>", b"</TEST>"),
        delivered.replace(end, end.swapcase()),
        delivered.replace(b"</script>", b"x</script>"),
        delivered.replace(script, script * 2),
        delivered.replace(b"/assets", b"//other"),
        delivered + b"x",
    ):
        with pytest.raises(ValueError):
            check_member(index, url, bad, "EX-99.1")


def test_same_day_event_must_match_its_index_row():
    from valuation.ledger_intake import check_member

    body = cover("8-K")
    path = "/Archives/edgar/data/1/000000000125000001/event.htm"
    index = f'<tr><td>1</td><td>event</td><td><a href="/ix?doc={path}">event.htm</a></td><td>8-K</td><td>{len(body)}</td></tr>'.encode()
    url = "https://www.sec.gov" + path
    check_member(index, url, body, "8-K")
    check_member(
        index,
        url,
        body.replace(
            b"</body>", b'<script type="text/javascript"  src="/assets/a"></script></body>'
        ),
        "8-K",
    )
    for page, linked, content in [
        (index, url, body.replace(b"<body>", b"<body>other event")),
        (index, url + "x", body),
        (index + index, url, body),
        (index.replace(b"8-K", b"8-K/A"), url, body),
    ]:
        with pytest.raises(ValueError):
            check_member(page, linked, content, "8-K")


@pytest.mark.parametrize(
    "suffix", [".xsd", "_htm.xml", "_cal.xml", "_pre.xml", "_lab.xml", "_def.xml"]
)
def test_html_and_truncated_xml_are_not_filing_components(suffix):
    from valuation.ledger_intake import validate_component

    for raw in (cover("10-K"), b"<broken></broken", b"<empty/>"):
        with pytest.raises(ValueError):
            validate_component(
                raw,
                "report" + suffix,
                dict(form="10-K", end="2025-12-19"),
                "0000000001",
                ({"report.xsd"}, {"https://example.org/schema"}),
            )


def test_filing_specific_schema_and_linkbase():
    from valuation.ledger_intake import validate_component

    schemas = ({"report.xsd"}, {"https://example.org/schema"})
    xsd = b'<schema xmlns="http://www.w3.org/2001/XMLSchema" targetNamespace="https://example.org/schema"><element name="Label" type="string"/></schema>'
    link = b'<linkbase xmlns="http://www.xbrl.org/2003/linkbase" xmlns:xlink="http://www.w3.org/1999/xlink"><presentationLink><loc xlink:href="report.xsd#Label"/></presentationLink></linkbase>'
    validate_component(xsd, "report.xsd", {}, None, schemas)
    validate_component(link, "report_pre.xml", {}, None, schemas)
    for body, name in [
        (xsd, "other.xsd"),
        (xsd.replace(b"example.org", b"example.net"), "report.xsd"),
        (link, "report_cal.xml"),
        (link.replace(b"report.xsd", b"other.xsd"), "report_pre.xml"),
    ]:
        with pytest.raises(ValueError):
            validate_component(body, name, {}, None, schemas)


def test_unanswered_attempt_remains_charged_after_recovery(tmp_path):
    import json

    url = "https://data.sec.gov/submissions/CIK0000000001.json"

    def interrupted(_):
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        Budget(tmp_path, 3, transport=interrupted, sleep=lambda _: None)(url)
    log = tmp_path / "requests.jsonl"
    original = log.read_bytes()
    retry = Budget(tmp_path, 2, transport=lambda _: (200, b"ok", 0), sleep=lambda _: None)
    assert retry.calls == 1 and retry.unanswered == (1,)
    assert retry(url) == b"ok" and log.read_bytes().startswith(original)
    again = Budget(tmp_path, 250)
    assert again.unanswered == (1,) and again.calls == again.limit == 2
    assert [json.loads(line)["number"] for line in log.read_bytes().splitlines()] == [1, 2, 2]
    with pytest.raises(ValueError):
        again(url)


def test_mismatched_response_cannot_unlock_intake(tmp_path):
    import json

    url = "https://data.sec.gov/submissions/CIK0000000001.json"
    Budget(tmp_path, 3, transport=lambda _: (200, b"ok", 0), sleep=lambda _: None)(url)
    log = tmp_path / "requests.jsonl"
    request, response = map(json.loads, log.read_bytes().splitlines())
    for rows in (
        [response],
        [request, dict(response, request="f" * 64)],
        [request, response, response],
        [request, response, dict(request, number=2, limit=4)],
        [request, response, dict(request, number=3)],
    ):
        log.write_text("".join(json.dumps(x) + "\n" for x in rows))
        with pytest.raises(ValueError):
            Budget(tmp_path, 3)


def test_partial_http_body_is_a_failed_attempt_without_logging_bytes(tmp_path):
    from http.client import IncompleteRead

    def dropped(_):
        raise IncompleteRead(b"partial payload")

    url = "https://data.sec.gov/submissions/CIK0000000001.json"
    with pytest.raises(ValueError, match="transfer"):
        Budget(tmp_path, 2, transport=dropped, sleep=lambda _: None)(url)
    raw = (tmp_path / "requests.jsonl").read_bytes()
    assert b"failed" in raw and b"payload" not in raw
    assert Budget(tmp_path, 2).calls == 1


def test_numeric_cover_date_needs_matching_transform_and_period():
    from valuation.ledger_admission import validate_primary

    doc = dict(form="10-K", end="2025-12-03")
    original = cover("10-K", end=doc["end"])
    date_field = b'<ix:nonNumeric name="dei:DocumentPeriodEndDate"'
    numeric = original.replace(
        date_field,
        date_field
        + b' xmlns:t="http://www.xbrl.org/inlineXBRL/transformation/2020-02-12" format="t:date-month-day-year"',
    ).replace(b"2025-12-03</ix:", b"12/3/2025</ix:")
    validate_primary(numeric, doc, "0000000001")
    for bad in (
        numeric.replace(b"12/3/", b"3/12/"),
        numeric.replace(b"2020-02-12", b"2020-02-11"),
        numeric.replace(b"date-month-day", b"date-day-month"),
        numeric.replace(b"12/3/", b"12/003/"),
        original.replace(b"2025-12-03</ix:", b"12/3/2025</ix:"),
    ):
        with pytest.raises(ValueError):
            validate_primary(bad, doc, "0000000001")


def test_trailing_xdx_comments_must_be_intact_and_counted():
    from valuation.ledger_admission import check_member, validate_primary

    end = b"\n<!-- Field: Set; Name: xdx; ID: xdx_08B_extensions -->\n<!-- eJxFjd0K -->\n"
    original = cover("8-K/A") + end
    url = "https://www.sec.gov/Archives/edgar/data/1/000000000125000001/event.htm"
    link = url.removeprefix("https://www.sec.gov")
    page = f'<tr><td>1</td><td>event</td><td><a href="{link}">event.htm</a></td><td>8-K/A</td><td>{len(original)}</td></tr>'.encode()
    script = b'<script type="text/javascript"  src="/assets/a"></script>'
    delivered = original.replace(b"</body>", script + b"</body>")
    check_member(page, url, delivered, "8-K/A")
    validate_primary(delivered, dict(form="8-K/A", end="2025-12-19"), "0000000001")
    for bad in (
        delivered[:-6],
        delivered.replace(b"xdx_08B", b"other__"),
        delivered.replace(b"eJxF", b"<x/>"),
        delivered.replace(b"eJxF", b"eJxFX"),
        delivered + end,
    ):
        with pytest.raises(ValueError):
            check_member(page, url, bad, "8-K/A")
