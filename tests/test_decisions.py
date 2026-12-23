"""Private behavioral checks. No SEC, credentials, external quotes or book fixtures."""

import hashlib
import json
import sys
from datetime import date
from pathlib import Path

import pytest

from valuation import review
from valuation.cli import main, read
from valuation.decisions import assess, claim_state, validate_ledger, validate_sources
from valuation.history import digest
from valuation.screen import DEFAULT

DAY = date(2025, 12, 31)
SOURCE = read("examples/review.csv")[0]
DECISION = json.loads(Path("examples/exclude.json").read_text(encoding="utf8"))["decisions"][0]


def check(*records):
    return validate_ledger({"version": 1, "decisions": list(records)}, {"DEMO": SOURCE}, DAY)


@pytest.mark.parametrize(
    "change",
    [
        dict(amount=2),
        dict(before=15),
        dict(after=13),
        dict(after=float("nan")),
        dict(claim="preferred"),
        dict(security="OTHER"),
        dict(source_id="UNKNOWN"),
        dict(unit="USD"),
        dict(field="d1"),
        dict(tax_basis="pre-tax"),
        dict(recorded="2026-01-01"),
        dict(effective="2026-01-01"),
        dict(effective="2025-12-30"),
        dict(supersedes="bad"),
        dict(author_role=""),
        dict(rationale="  "),
        dict(id=" "),
    ],
)
def test_invalid_decision(change):
    with pytest.raises(ValueError):
        check(dict(DECISION, **change))


def test_overlap_and_chain():
    with pytest.raises(ValueError, match="duplicate"):
        check(DECISION, DECISION)
    with pytest.raises(ValueError, match="overlapping"):
        check(DECISION, dict(DECISION, id="another"))
    undo = dict(DECISION, id="D2", amount=2, before=14, after=16, supersedes="D1")
    assert check(DECISION, undo)["DEMO", "e2"]["after"] == 16
    with pytest.raises(ValueError, match="overlapping"):
        check(DECISION, undo, dict(undo, id="D3"))


@pytest.mark.parametrize(
    "change",
    [dict(claim=""), dict(available="2026-01-01"), dict(source_id=""), dict(review="real")],
)
def test_unsupported_source(change):
    with pytest.raises(ValueError):
        validate_sources([dict(SOURCE, **change)], DAY)


@pytest.mark.parametrize(
    "change,state",
    [
        ({}, "observed zero"),
        (dict(claim_date="2024-12-31"), "stale"),
        (dict(other_claim=""), "missing"),
        (dict(claim_date=""), "missing"),
        (dict(other_claim="10"), "other claims require reconciliation"),
        (dict(claim_date="2026-01-01"), "future"),
    ],
)
def test_claim_evidence(change, state):
    src = dict(SOURCE, **change)
    assert claim_state(src) == state
    result = assess(src, [], DEFAULT, DAY, {})
    assert ("projection" in result) == (state == "observed zero")


def test_sector_and_denominators():
    bank = assess(dict(SOURCE, security="NEW", industry="bank"), [], DEFAULT, DAY, {})
    assert "funding" in bank["warnings"][0] and "projection" not in bank
    # A different weighted denominator must not change reported per-ending-share book.
    assert (
        assess(dict(SOURCE, diluted_shares="1250"), [], DEFAULT, DAY, {})["projection"]["book"]
        == 100
    )
    assert "projection" not in assess(dict(SOURCE, ending_shares="0"), [], DEFAULT, DAY, {})


@pytest.fixture
def session(tmp_path, monkeypatch):
    def cli(*args, reject=False):
        monkeypatch.setattr(
            sys, "argv", ["valuation", *map(str, args), "--out", str(tmp_path), "--offline"]
        )
        if reject:
            with pytest.raises(SystemExit) as error:
                main()
            assert error.value.code == 2
            return
        assert main() is None
        stem = (
            "stored-" + args[1]
            if args[0] == "replay"
            else "historical"
            if "--as-of" in args
            else "review"
        )
        return json.loads((tmp_path / (stem + ".json")).read_text(encoding="utf8"))

    def scan(
        name="initial",
        prices="examples/prices.csv",
        source="examples/review.csv",
        extra=(),
        reject=False,
    ):
        return cli(
            "scan",
            "--watchlist",
            source,
            "--prices",
            prices,
            "--decisions",
            f"examples/{name}.json",
            *extra,
            reject=reject,
        )

    return cli, scan


def test_sequential_and_reverse(session, tmp_path):
    cli, scan = session
    a = scan()
    b = scan(prices="examples/moved.csv")
    c = scan("exclude", "examples/moved.csv")
    d = scan("reverse")
    original, moved, adjusted, restored = [x["rows"][0] for x in [a, b, c, d]]
    assert original["projection"] == moved["projection"]
    assert original["projection"]["value"] == 150
    assert [x["premium"] for x in [original, moved, adjusted, restored]] == pytest.approx(
        [-25, 5, 155 - 145 / 1.1, -25]
    )
    assert adjusted["projection"]["value"] == pytest.approx(145 / 1.1)
    assert adjusted["reported"] == SOURCE and adjusted["inputs"]["e2"] == 14
    assert [x["payout"] for x in adjusted["projection"]["years"]] == [5, 6]
    assert restored["input_id"] == original["input_id"]
    assert restored["projection"] == original["projection"]
    assert restored["growth"] == original["growth"]
    assert d["run_id"] != a["run_id"]
    assert d["manifest"]["prior_id"] == c["run_id"]
    assert (
        c["manifest"]["sources"]["watchlist"]["sha256"]
        == hashlib.sha256(Path("examples/review.csv").read_bytes()).hexdigest()
    )
    assert adjusted["attribution"]["previous"]["steps"][0]["input"] == "e2"
    bridge = adjusted["attribution"]["since_start"]

    # Independent year-two perpetuity inversion, S1 residual is 5.
    def growth(p, e):
        return 0.1 - (e - 11) / (1.1 * (p - 100) - 5)

    for order in ["steps", "reverse_steps"]:
        x, y = bridge[order]
        assert [x["input"], y["input"]] == (
            ["quote", "e2"] if order == "steps" else ["e2", "quote"]
        )
        assert x["premium_change"] + y["premium_change"] == pytest.approx(30 + 20 / 1.1)
        assert x["growth_change"] + y["growth_change"] == pytest.approx(
            growth(155, 14) - growth(125, 16)
        )
    assert bridge["interaction"]["growth_change"] == pytest.approx(
        growth(155, 14) - growth(125, 14) - growth(155, 16) + growth(125, 16)
    )
    assert bridge["interaction"]["premium_change"] == pytest.approx(0)
    assert abs(bridge["residual"]["growth_change"]) < 1e-14
    assert bridge["rounding"]["growth_change"] == pytest.approx(0.0001)
    assert c["manifest"]["assumptions"]["DEMO"]["forecast"]["e2"] == 14
    assert c["manifest"]["assumptions"]["DEMO"]["price_basis"]["basis"] == "raw"
    assert cli("replay", c["run_id"]) == c
    assert (tmp_path / "assessments/latest").read_text() == d["run_id"]
    assert not (tmp_path / "history.duckdb").exists()


def test_replay_and_historical_are_distinct(session, tmp_path):
    cli, scan = session
    watch = tmp_path / "current.csv"
    quotes = tmp_path / "current-prices.csv"
    watch.write_bytes(Path("examples/review.csv").read_bytes())
    quotes.write_bytes(Path("examples/prices.csv").read_bytes())
    first = scan(source=watch, prices=quotes)
    watch.write_text(watch.read_text().replace(",16,6,", ",18,6,").replace(",S2,", ",S2-A,"))
    quotes.write_bytes(Path("examples/moved.csv").read_bytes())
    current = scan(source=watch, prices=quotes)
    assert current["rows"][0]["projection"]["value"] != 150
    historical = scan(source=watch, prices=quotes, extra=("--as-of", "2025-12-31"))
    assert historical["rows"][0]["input_id"] == current["rows"][0]["input_id"]
    assert historical["manifest"]["prior_id"] is None
    watch.write_text("broken")
    quotes.write_text("broken")
    assert cli("replay", first["run_id"]) == first
    assert (tmp_path / "assessments/latest").read_text() == current["run_id"]


@pytest.mark.parametrize("kind", ["stale", "split", "missing", "currency"])
def test_withhold_without_making_up_zero(session, tmp_path, kind):
    _, scan = session
    scan()
    p = tmp_path / "prices.csv"
    if kind != "missing":
        q = Path("examples/prices.csv").read_text()
        p.write_text(
            q.replace(
                *{
                    "stale": ("12-31", "12-30"),
                    "split": ("raw", "split_adjusted"),
                    "currency": ("USD", "EUR"),
                }[kind]
            )
        )
    result = scan(prices=p)["rows"][0]
    assert result["projection"]["value"] == 150 and "growth" not in result
    assert result["attribution"]["previous"]["steps"][0]["premium_change"] is None


def test_snapshot_integrity(session, tmp_path, monkeypatch):
    cli, scan = session
    first = scan("exclude")
    scan(reject=True)
    uid = first["run_id"]
    store = tmp_path / "assessments"
    assert (store / "latest").read_text() == uid
    cli("replay", uid, "--prices", "examples/prices.csv", reject=True)
    cli("replay", "../invalid", reject=True)
    cli("replay", "a" * 64, reject=True)
    with monkeypatch.context() as m:
        m.setattr(review, "revision", lambda: "other code")
        cli("replay", uid, reject=True)
    f = store / (uid + ".json")
    data = json.loads(f.read_text(encoding="utf8"))
    data["manifest"]["sources"]["watchlist"]["text"] += " "
    f.write_text(json.dumps(data), encoding="utf8")
    cli("replay", uid, reject=True)
    rehashed = digest(data)
    (store / (rehashed + ".json")).write_text(json.dumps(data), encoding="utf8")
    cli("replay", rehashed, reject=True)


def test_html_and_duplicate_keys(tmp_path, session):
    cli, _ = session
    side = tmp_path / "side.json"
    raw = Path("examples/exclude.json").read_text()
    side.write_text(raw.replace('"version": 1', '"version": 1, "version": 1'))
    args = ("scan", "--watchlist", "examples/review.csv", "--decisions", side)
    cli(*args, reject=True)
    side.write_text(raw.replace("Exclude", "<script>bad()</script> Exclude"))
    cli(*args)
    html = (tmp_path / "review.html").read_text(encoding="utf8")
    assert "Interaction" in html and "Unexplained" in html and "Display rounding" in html
    assert "<script>bad()" not in html and "&lt;script&gt;bad()" in html
