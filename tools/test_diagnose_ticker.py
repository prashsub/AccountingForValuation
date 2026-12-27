import json
import sys

import pytest
from diagnose_ticker import EXPECTED, SLOTS, diagnose, main

from valuation.history import digest
from valuation.ledger_transform import reconcile_periods


def test_reproduce_period_loss_without_statement_amounts():
    values = {"sales": object(), "assets": object(), "book": object()}
    mapping = dict(source={}, start=None, span=None, reported=values, conflicts=[])
    maps = {"annual": ("mapping", mapping)}
    outcome = reconcile_periods(maps, {}, None, [])
    assert outcome["periods"]["annual"]["reported"]["sales"] is values["sales"]
    period = outcome["periods"]["annual"]
    assert period["values"]["sales"] is values["sales"]
    assert "liabilities" not in period["values"] and "parent" not in period["values"]
    assert outcome["issues"][0]["reason"] == "judgment"
    assert outcome["issues"][0]["scope"] == "annual missing liabilities"
    assert "trailing" not in outcome
    del values["book"]
    control = reconcile_periods(maps, {}, None, [])
    assert control["periods"]["annual"]["values"]["sales"] is values["sales"]


def line(name, state):
    return dict(
        measure=name,
        facts=["located"],
        reported=True,
        standardized=True if state == "available" else None,
        gap=None if state == "available" else state,
    )


def review(periods):
    view = dict(
        schema="financial-input-1",
        periods=periods,
        facts={"located": {}},
        issues=[dict(reason="judgment", scope="annual")],
    )
    row = dict(
        request=dict(excluded=[], symbol="SENSITIVE"),
        attempted=True,
        stop="common_claim",
        statements=view,
    )
    return dict(schema="financial-review-1", rows=[row])


def test_flags_balance_candidate_never_reclassifies_or_infers():
    report = review(
        {
            "annual": dict(
                statements=dict(
                    income=[line("sales", "standardization unavailable")],
                    balance=[
                        line("book", "standardization unavailable"),
                        line("assets", "available"),
                    ],
                )
            )
        }
    )
    before = json.dumps(report)
    out = diagnose(report, "assisted")
    assert before == json.dumps(report)
    assert out["first_stop"] == {"common_claim": 1}
    assert out["dates_to_check_by_absent_balance_input"] == {"liabilities": 1}
    item = out["rows"][0]
    assert item["investigate"]["annual"]["inspect_separately"] == ["sales"]
    assert not any(out["all_slots_available"].values())
    assert "SENSITIVE" not in json.dumps(out)
    section = report["rows"][0]["statements"]["periods"]["annual"]["statements"]
    section["balance"].append(line("liabilities", "competing contexts"))
    assert not diagnose(report, "first")["rows"][0]["investigate"]


def test_one_bad_line_matters_even_with_remaining_slots():
    report = review(
        {
            s: dict(
                statements={
                    k: [line(n, "available") for n in names] for k, names in EXPECTED.items()
                }
            )
            for s in SLOTS
        }
    )
    periods = report["rows"][0]["statements"]["periods"]
    periods["annual"]["statements"]["cash"][0]["facts"] = ["broken"]
    periods["previous"]["statements"]["income"][0] = line("sales", "competing contexts")
    out = diagnose(report, "refresh")
    assert out["all_slots_available"] == {"income": 0, "balance": 1, "cash": 0}
    assert out["rows"][0]["gaps"]["annual"]["cash"]["cash_flow"] == "unlocated"


def test_unavailable_rights_and_unknowns_remain_in_denominator():
    report = review({})
    report["rows"] += [
        dict(request=dict(excluded=["specialist"]), attempted=False, stop="excluded"),
        dict(request=dict(excluded=[]), attempted=False, stop="unattempted"),
        dict(request=dict(excluded=[]), attempted=True, stop="rights"),
    ]
    out = diagnose(report, "first")
    assert (out["requested"], out["excluded"], out["denominator"]) == (4, 1, 3)
    assert sum(out["first_stop"].values()) == 3
    assert [r["position"] for r in out["rows"]] == [1, 3, 4]
    assert out["rows"][-1]["unmeasured"]


def test_cli_reopens_pinned_run_and_rejects_changes(tmp_path, monkeypatch):
    def retain(folder, doc):
        key = digest(doc)
        path = tmp_path / folder / (key + ".json")
        path.parent.mkdir()
        path.write_text(json.dumps(doc))
        return key

    config, original, target = [tmp_path / n for n in ("config", "original", "out")]
    config.write_text(json.dumps(dict(store=str(tmp_path), rights=str(tmp_path / "rights"))))
    at = "2025-12-19"
    original.write_text(
        json.dumps(
            dict(
                schema="request-list-1",
                rows=[dict(symbol="SENSITIVE", alias="SENSITIVE", cutoff=at, excluded=[])],
            )
        )
    )
    row = dict(input="SENSITIVE", cutoff=at)
    plan = retain("plans", dict(schema="intake-1", vintage=at, rows=[row]))
    accounts = retain("accounts", dict(schema="accounts-1", rows=[row]))
    frozen = retain("frozen", dict(schema="frozen-1", rows=[dict(row, issues=[])]))
    run = retain(
        "runs",
        dict(schema="ticker-review-1", plan=plan, accounts=accounts, profiles=[{}], frozen=frozen),
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "diagnose_ticker.py",
            "--config",
            str(config),
            "--run",
            run,
            "--inventory",
            str(original),
            "--pass-type",
            "first",
            "--output",
            str(target),
        ],
    )
    main()
    assert json.loads(target.read_text())["first_stop"] == {"discovery": 1}
    assert "SENSITIVE" not in target.read_text()
    with pytest.raises(SystemExit):
        main()
    target.unlink()
    (tmp_path / "runs" / (run + ".json")).write_text("{}")
    with pytest.raises(SystemExit):
        main()
    assert not target.exists()
