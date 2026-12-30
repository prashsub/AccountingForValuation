"""Replay public submission metadata under alternate page boundaries."""

import hashlib
import json

import pytest

from valuation.filing_history import FilingGap, Submissions, window
from valuation.forecast_bridge import events
from valuation.history import digest

ISSUER = "0000789019"
FIRST = "2026-11-04"
LAST = "2026-11-05"
NAME = "CIK0000789019-submissions-001.json"


def columns(index):
    return {
        key: [value[index]]
        for key, value in {
            "accessionNumber": ("0001193125-26-447173", "0001193125-26-448357"),
            "form": ("8-K", "8-K"),
            "filingDate": (FIRST, LAST),
            "reportDate": ("2026-10-29", FIRST),
            "acceptanceDateTime": ("2026-11-04T21:01:27.000Z", "2026-11-05T11:01:52.000Z"),
            "items": ("8.01,9.01", "5.02"),
            "primaryDocument": ("d178557d8k.htm", "d177209d8k.htm"),
        }.items()
    }


def split(tmp_path, *, page=None, recent=None, observed="2026-11-07T10:00:00Z", **change):
    info = dict(name=NAME, filingCount=1, filingFrom=FIRST, filingTo=FIRST)
    info.update(change)
    root = json.dumps(
        dict(cik=ISSUER, filings=dict(recent=recent or columns(1), files=[info]))
    ).encode()
    url = "https://data.sec.gov/submissions/" + NAME
    path = tmp_path / "objects" / digest(url) / "raw"
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = json.dumps(page or columns(0)).encode()
    path.write_bytes(raw)
    receipt = dict(url=url, sha256=hashlib.sha256(raw).hexdigest(), observed=observed)
    binding = {
        ISSUER: dict(
            url="https://data.sec.gov/submissions/CIK" + ISSUER + ".json",
            sha256=hashlib.sha256(root).hexdigest(),
            observed=observed,
            pages={NAME: receipt},
        )
    }
    file = tmp_path / (digest(binding) + ".json")
    file.write_text(json.dumps(binding))
    return Submissions(root, file), path


def test_nonempty_recent_requires_history_even_at_boundary(tmp_path):
    docs, path = split(tmp_path)
    result = events(docs, FIRST, "2026-11-06")
    assert [x["day"] for x in result] == ["2026-11-06", LAST]
    assert [x["day"] for x in events(docs, FIRST, LAST)] == [LAST]
    raw = path.read_bytes()
    path.unlink()
    with pytest.raises(FilingGap):
        events(docs, FIRST, "2026-11-06")
    assert events(docs, LAST, "2026-11-06") == result[:1]
    path.write_bytes(raw)
    assert events(docs, FIRST, "2026-11-06") == result


def test_filing_window_rejects_conflicts_stale_time_and_wrong_identity(tmp_path):
    duplicate = columns(0)
    docs, _ = split(tmp_path, recent=duplicate)
    assert len(events(docs, FIRST, LAST)) == 1
    docs, _ = split(tmp_path, recent=dict(duplicate, items=[""]))
    with pytest.raises(FilingGap):
        events(docs, FIRST, LAST)
    for overrides in (
        dict(observed="2026-11-05T12:00:00Z"),
        dict(filingCount=2),
        dict(filingFrom=LAST),
        dict(name=NAME.replace("001", "002")),
    ):
        docs, _ = split(tmp_path, **overrides)
        with pytest.raises(FilingGap):
            events(docs, FIRST, "2026-11-06")
    docs, _ = split(tmp_path)
    with pytest.raises(FilingGap):
        window(docs, "0000093410", FIRST, LAST, docs.sha)
    with pytest.raises(FilingGap):
        window(docs, ISSUER, FIRST, LAST, "")
    docs["filings"]["files"].clear()
    with pytest.raises(FilingGap):
        events(docs, FIRST, LAST)


@pytest.mark.parametrize(
    "form,items",
    [
        ("8-K", "5.03,9.01"),
        ("8-K/A", "9.01,\t3.03 , 3.03"),
        ("8-K", " 3.02\t,9.01"),
        ("8-K/A", "9.01, 5.03 "),
    ],
)
def test_preopening_amendment_cannot_be_dropped_or_moved_to_another_accession(form, items):
    from valuation.filing_history import amendments

    recent = dict(
        accessionNumber=["0000950170-24-087843", "0001193125-23-181341"],
        filingDate=["2024-07-30", "2023-07-03"],
        acceptanceDateTime=["2024-07-30T20:06:22.000Z", "2023-07-03T20:05:34.000Z"],
        reportDate=["2024-06-30", "2023-07-01"],
        form=["10-K", form],
        primaryDocument=["msft-20240630.htm", "d288670d8k.htm"],
        items=["", items],
    )
    for key, values in columns(1).items():
        recent[key].extend(values)
    sub = Submissions(json.dumps(dict(cik=ISSUER, filings=dict(files=[], recent=recent))).encode())
    exports = {ISSUER: (None, sub, [None, sub.sha])}
    record = dict(
        terms_from="2016-12-01",
        amendments=dict(source=sub.sha, events=[], assessment="search control only"),
    )
    snap = dict(
        identity=dict(
            issuer=ISSUER, opening="2024-06-30", closing="2025-06-30", cutoff="2025-12-19"
        ),
        links={
            "description": dict(
                filed="2024-07-30",
                url="https://www.sec.gov/Archives/edgar/data/789019/000095017024087843/msft-ex4_26.htm",
            )
        },
    )
    with pytest.raises(FilingGap, match="pre-opening"):
        amendments(snap, record, exports, "2025-06-30")
    event = ["2023-07-03", "0001193125-23-181341", items]
    record["amendments"]["events"] = [event]
    if items != "5.03,9.01":
        event[2] = ",".join(x.strip() for x in items.split(","))
        with pytest.raises(FilingGap, match="pre-opening"):
            amendments(snap, record, exports, "2025-06-30")
        event[2] = items
    assert amendments(snap, record, exports, "2025-06-30")["start"] == "2016-12-01"
    record["amendments"]["events"][0][1] = recent["accessionNumber"][0]
    with pytest.raises(FilingGap, match="pre-opening"):
        amendments(snap, record, exports, "2025-06-30")


def test_padded_unrelated_items_leave_window_unchanged(tmp_path):
    from valuation.filing_history import amendments

    page = dict(columns(0), items=[" 8.01, 9.01 "])
    sub, _ = split(tmp_path, page=page)
    snap = dict(identity=dict(issuer=ISSUER, opening=FIRST, closing=LAST, cutoff=LAST), links={})
    review = dict(source=sub.sha, events=[], assessment="control")
    record = dict(terms_from=FIRST, amendments=review)
    proof = amendments(snap, record, {ISSUER: (None, sub, [None, sub.sha])}, LAST)
    assert proof == window(sub, ISSUER, FIRST, LAST, sub.sha).proof
