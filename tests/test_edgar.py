import json
from types import SimpleNamespace
from urllib.error import HTTPError

import pytest

from valuation import edgar
from valuation.history import connect
from valuation.screen import DEFAULT
from valuation.sec import analyze, refresh

CIK = "0000000100"
ISSUER = dict(cik=CIK, security="TEST", industry="operating", unit=1, **{"class": "common"})
ACC = "0000000100-25-000001"


def feed(tmp_path, amend=False):
    cols = {k: [] for k in ("reportDate", "form", "filingDate", "accessionNumber")}
    tags = {}
    for i in range(4 + int(amend)):
        year = min(i, 3) + 2021
        end = f"{year}-12-31"
        acc = ACC if i == 3 else f"0000000100-2{i}-000002"
        form = "10-K" if i != 4 else "10-K/A"
        filed = f"{year + 1}-02-11" if i != 4 else "2025-05-01"
        for k, v in zip(cols, (end, form, filed, acc)):
            cols[k].append(v)
        for tag, val in [
            ("Assets", 200 + 5 * i),
            ("Liabilities", 100),
            ("StockholdersEquity", 100 + 5 * i),
            ("NetIncomeLossAvailableToCommonStockholdersBasic", 15),
            ("CommonStockSharesOutstanding", 10),
        ]:
            unit = "shares" if tag.startswith("Common") else "USD"
            series = tags.setdefault(tag, dict(units={unit: []}))["units"][unit]
            f = dict(end=end, accn=acc, filed=filed, form=form, fy=year, fp="FY", val=val)
            if tag.startswith("Net"):
                f["start"] = f"{year}-01-01"
            series.extend([f, f])
    sub = dict(cik=CIK, sic="3000", filings=dict(recent=cols))
    facts = dict(cik=100, facts={"us-gaap": tags})
    for name, data in [("facts", facts), ("submissions", sub)]:
        (tmp_path / f"{CIK}-{name}.json").write_text(json.dumps(data))
    return sub, facts


def test_replay(tmp_path):
    feed(tmp_path)
    with connect(tmp_path) as db:
        docs, state = edgar.ingest(db, CIK, tmp_path, True, "")
        assert state == "updated" and len(docs) == 4
        assert edgar.ingest(db, CIK, tmp_path, True, "")[1] == "unchanged"
        assert len(docs[ACC]["facts"]) == 5
        moves = dict(oci=0, dividends=10, issues=0, buybacks=0, direct=0)
        issuer = dict(ISSUER, stable=True, reviewed_through=ACC, bridges={a: moves for a in docs})

        def calc(day):
            row = dict(inputs={}, warnings=[])
            analyze(row, docs, issuer, day)
            return row

        initial = calc("2025-02-12")
        assert initial["scenario"]["earnings"] == pytest.approx(115 * 15 / 105)
        feed(tmp_path, True)
        docs, state = edgar.ingest(db, CIK, tmp_path, True, "")
        assert state == "updated" and len(docs) == 5
        assert calc("2025-05-01") == initial
        revised = calc("2025-05-02")
        assert revised["annual"][-1]["book"] == 120 and "scenario" not in revised
        assert revised["warnings"]
        assert [f["val"] for f in docs[ACC]["facts"] if f["field"] == "assets"] == [215]


def test_feed_errors(tmp_path, monkeypatch):
    sub, raw = feed(tmp_path)
    args = SimpleNamespace(offline=False, as_of="2025-04-01")
    cfg = {"issuers": [ISSUER], "imports": str(tmp_path)}
    with connect(tmp_path) as db:
        monkeypatch.setattr(
            edgar, "download", lambda url, agent: sub if "submissions" in url else raw
        )
        assert edgar.ingest(db, CIK, tmp_path, False, "")[1] == "updated"
        assert edgar.ingest(db, CIK, tmp_path, False, "")[1] == "unchanged"

        def fail(*args):
            raise OSError("unavailable")

        monkeypatch.setattr(edgar, "download", fail)
        assert refresh(db, cfg, args, DEFAULT, "v")[0]["failed"]
        args.offline = True
        (tmp_path / f"{CIK}-facts.json").write_text("broken")
        assert refresh(db, cfg, args, DEFAULT, "v")[0]["failed"]


def test_throttle(monkeypatch):
    waits = []

    def limit(*args, **kwargs):
        raise HTTPError("https://data.sec.gov", 429, "limit", {"Retry-After": "12"}, None)

    monkeypatch.setattr(edgar, "urlopen", limit)
    monkeypatch.setattr(edgar.time, "sleep", waits.append)
    with pytest.raises(HTTPError):
        edgar.download("https://data.sec.gov", "Fixture test@example.invalid")
    assert waits == [0.5, 12, 0.5, 20, 0.5]
    with pytest.raises(ValueError):
        edgar.download("https://data.sec.gov", "")


def test_intervals():
    assert edgar.available("2025-01-03", "2025-01-03T21:05:00-05:00") == "2025-01-05"
    assert edgar.duration("2023-01-01", "2024-01-06") == "annual"
    assert edgar.duration("2024-01-01", "2024-03-31") == "quarter"

    def flow(y, end, val):
        return dict(
            cik=CIK,
            scope="issuer-wide",
            start=f"{y}-01-01",
            end=f"{y}-{end}",
            unit="USD",
            field="income",
            val=val,
        )

    a, c, p = flow(2024, "12-31", 100), flow(2025, "06-30", 60), flow(2024, "06-30", 48)
    assert edgar.trailing(a, c, p) == 112
    for bad in [
        dict(c, start="2025-02-01"),
        dict(c, unit="shares"),
        dict(c, field="eps"),
        dict(c, cik="2"),
    ]:
        with pytest.raises(ValueError):
            edgar.trailing(a, bad, p)
