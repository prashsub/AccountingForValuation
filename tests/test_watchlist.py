from copy import deepcopy
from unittest.mock import patch

import pytest

from valuation import watchlist


def sample():
    return dict(
        issuer="DEMO",
        kind="operating",
        claim="common",
        filing="A",
        end="2025-09-30",
        filed="2025-10-30",
        observed="2025-11-02",
        capital=1000,
        profit=200,
        tax=50,
        investment=100,
        increment=10,
        shares=10,
        terminal_return=170 / 1200,
        quote=dict(
            security="DEMO",
            date="2025-12-31",
            provider="original",
            currency="USD",
            basis="raw",
            close=125,
        ),
    )


DAY = "2025-12-31"


def run(items, prior=None, **kwargs):
    return watchlist.refresh(items, DAY, prior=prior, **kwargs)


def test_incremental_refresh():
    items = [
        dict(sample(), issuer=name, quote=dict(sample()["quote"], security=name))
        for name in ["NEW", "STILL", "REVISED", "NOQUOTE", "BANK", "ERROR", "UNKNOWN", "STALE"]
    ]
    original = deepcopy(items)
    old = run(items)
    assert items == original
    items[0].update(filing="B", profit=210)
    items[2].update(filing="A/A", profit=195)
    items[3].pop("quote")
    items[4]["kind"] = "bank"
    items[5]["failure"] = True
    items[6]["claim"] = None
    items[7]["end"] = "2024-01-01"
    with patch("valuation.engines.forward", wraps=watchlist.engines.forward) as fw:
        updated = run(items, old)
        assert fw.call_count == 2
    rows = updated["rows"]
    assert rows["STILL"] == old["rows"]["STILL"]
    assert (
        rows["NEW"]["values"]["projection"]["value"]
        > 150
        > rows["REVISED"]["values"]["projection"]["value"]
    )
    assert "values" in rows["NOQUOTE"] and "policy" not in rows["NOQUOTE"]
    for name, reason in [
        ("NOQUOTE", "price"),
        ("BANK", "bank"),
        ("ERROR", "provider"),
        ("UNKNOWN", "claim"),
        ("STALE", "stale"),
    ]:
        assert reason in rows[name]["reason"]
        assert rows[name]["status"] == "withheld"
    assert "values" not in rows["ERROR"]
    assert run(items, updated) == updated
    assert run(original, updated)["rows"]["ERROR"] == old["rows"]["ERROR"]


def test_quote_threshold_and_stale_ids():
    x = sample()
    old = run([x])
    x["quote"]["close"] = 155
    with patch("valuation.engines.forward", side_effect=AssertionError):
        moved = run([x], old)
        with patch("valuation.engines.inverse", side_effect=AssertionError):
            revised = run([x], moved, cushion=0.1)
    a, b, c = [r["rows"]["DEMO"] for r in [old, moved, revised]]
    assert a["forward_id"] == b["forward_id"] == c["forward_id"]
    assert a["inverse_id"] != b["inverse_id"] == c["inverse_id"]
    assert b["policy"] != c["policy"]
    x["shares"] = 12
    assert "conflict" in run([x], revised)["rows"]["DEMO"]["reason"]
    revised["rows"]["DEMO"]["status"] = "altered"
    with pytest.raises(ValueError):
        run([x], revised)


def test_cutoff_and_provider():
    x = sample()
    for key in ("filed", "observed"):
        assert (
            "unavailable"
            in run([dict(x, **{key: DAY if key == "filed" else "2026-01-01"})])["rows"]["DEMO"][
                "reason"
            ]
        )

    def broken(_):
        raise OSError("private error detail")

    result = run([x], reader=broken)
    assert "private" not in str(result)
    assert "provider" in result["rows"]["DEMO"]["reason"]
    with pytest.raises(ValueError):
        watchlist.refresh([x], "2025-12-30", prior=result)


@pytest.mark.parametrize("bad_first", [True, False])
def test_quote_failure_is_local_and_bounded(bad_first):
    good = sample()
    expected = run([good])["rows"]["DEMO"]
    quote = dict(good["quote"], security="BAD")
    for bad_quote in [
        dict(quote, provider=42),
        dict(quote, provider=["private"]),
        dict(quote, date="private" * 200),
        dict(quote, date=1),
        dict(quote, currency={}),
        dict(quote, basis=True),
        dict(quote, close=True),
        dict(quote, close="private" * 200),
        dict(quote, close=10**500),
        ["private"],
    ]:
        bad = dict(good, issuer="BAD", quote=bad_quote)
        rows = run([bad, good] if bad_first else [good, bad])["rows"]
        assert rows["DEMO"] == expected
        row = rows["BAD"]
        assert row["status"] == "withheld" and "policy" not in row and "quote" not in row
        assert row["reason"] and len(row["reason"]) < 100 and "private" not in str(row)


@pytest.mark.parametrize(
    "change",
    [dict(shares=0), dict(shares=True), dict(capital=0), dict(tax="bad"), dict(investment=-1000)],
)
def test_first_valid_filing_after_rejection(change):
    good = sample()
    bad = dict(good, **change)
    first = run([bad])
    row = first["rows"]["DEMO"]
    assert row["status"] == "withheld" and row["reason"]
    assert not first["bindings"] and "source_id" not in row
    assert row["rejected_id"] and run([bad], first) == first
    retry = run([good], first)
    assert retry == run([good]) and retry["rows"]["DEMO"]["reason"] is None
    conflict = run([dict(good, shares=12)], retry)
    assert "conflict" in conflict["rows"]["DEMO"]["reason"]
    assert run([good], conflict) == retry
    assert not first["bindings"]


@pytest.mark.parametrize(
    "change", [dict(quote=None), dict(increment="bad"), dict(terminal_return="bad")]
)
def test_valid_filing_bound_before_downstream_failure(change):
    good = sample()
    first = run([dict(good, **change)])
    row = first["rows"]["DEMO"]
    assert row["status"] == "withheld" and row["reason"]
    assert list(first["bindings"].values()) == [row["source_id"]]
    conflict = run([dict(good, profit=250)], first)
    assert "conflict" in conflict["rows"]["DEMO"]["reason"]
    assert conflict["bindings"] == first["bindings"]
    assert run([good], conflict) == run([good])


def test_unusable_filing_keys_never_bind():
    for key in ("   ", 1, None):
        rejected = run([dict(sample(), filing=key)])
        assert not rejected["bindings"]
        assert rejected["rows"]["DEMO"]["reason"] == "missing filing ID"
