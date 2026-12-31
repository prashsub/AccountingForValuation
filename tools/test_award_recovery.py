import runpy
from pathlib import Path

diagnose = runpy.run_path(str(Path(__file__).with_name("award_recovery.py")))


def test_missing_is_not_zero_and_conflicts_are_retained():
    select = diagnose["resolve"]
    assert select([])["amount"] is None
    row = dict(concept="same", value="0", key="a", context="c", decimals="0", ordinal=2)
    assert select([row])["amount"] == 0
    assert select([row, dict(row, key="b", value="1")])["amount"] is None


def facts():
    x = diagnose["X"]
    gaap = "{http://fasb.org/us-gaap/2025}"
    axis = [x + "segment", gaap + "AwardTypeAxis", gaap + "RestrictedStockUnitsRSUMember"]
    common = dict(entity="1", scheme="http://www.sec.gov/CIK", scope="dimensional", axes=[axis])
    contexts = {
        "open": dict(common, instant="2024-12-31", start=None, end=None),
        "close": dict(common, instant="2025-12-31", start=None, end=None),
        "year": dict(common, instant=None, start="2025-01-01", end="2025-12-31"),
    }
    data = dict(contexts=contexts, units={"shares": [[x + "unit", x + "shares"]]}, rows=[])

    def add(tag, value, ctx="year", namespace=gaap, unit="shares"):
        key = len(data["rows"])
        data["rows"].append(dict(concept=namespace + diagnose["PREFIX"] + tag,
                                 ordinal=key, key=str(key), context=ctx, value=str(value),
                                 unit=unit, decimals="0"))
    add("NonvestedNumber", 10, "open")
    add("GrantsInPeriod", 5)
    add("VestedInPeriod", 2)
    add("ForfeitedInPeriod", 1)
    add("NonvestedNumber", 11, "close")
    return data, add


def inspect(data):
    return diagnose["analyze"](data, "1", "2025-01-01", "2025-12-31")


def test_review_extension_is_separate_and_never_doubled():
    data, add = facts()
    assert inspect(data)["awards"][0]["difference_shares"] == 1
    add("PerformanceAdjustment", -1, namespace="{http://example.org/2025}")
    row, = inspect(data)["awards"]
    assert row["difference_shares"] == 1 and row["difference_if_included"] == 0
    assert row["extension_candidate"]["evidence"][0]["concept"].startswith("{http://example.org/")
    add("AdjustmentForPerformanceAchievement", -1)
    row, = inspect(data)["awards"]
    assert row["difference_shares"] == 0 and row["difference_if_included"] is None


def test_recheck_on_later_period_and_reversal():
    data, add = facts()
    add("AdjustmentForPerformanceAchievement", -1)
    assert inspect(data)["awards"][0]["difference_shares"] == 0
    grant = data["rows"].pop(1)
    assert inspect(data)["awards"][0]["difference_shares"] is None
    data["rows"].append(grant)
    assert inspect(data)["awards"][0]["difference_shares"] == 0
    assert diagnose["analyze"](data, "1", "2026-01-01", "2026-12-31")["awards"][0]["difference_shares"] is None
    assert not diagnose["analyze"](data, "2", "2025-01-01", "2025-12-31")["awards"]


def test_member_and_unit_mismatch_never_fill_the_gap():
    data, add = facts()
    data["rows"][1]["unit"] = "unknown"
    data["contexts"]["other"] = dict(data["contexts"]["year"], axes=[
        [*data["contexts"]["year"]["axes"][0][:2], "{http://example.org}OtherMember"]])
    add("GrantsInPeriod", 5, "other")
    cases = inspect(data)["awards"]
    assert len(cases) == 2 and all(r["difference_shares"] is None for r in cases)


def test_cash_is_separate_from_equity_and_unknown_when_absent():
    data, _ = facts()
    assert inspect(data)["cash_less_equity_usd"] is None
    data["units"]["usd"] = [[diagnose["X"] + "unit", diagnose["USD"]]]
    data["contexts"]["total"] = dict(data["contexts"]["year"], scope="undimensioned", axes=[])
    for tag, name in diagnose["TAX"].items():
        data["rows"].append(dict(concept="{http://fasb.org/us-gaap/2025}" + tag,
                                 ordinal=10, key=name, context="total", decimals="0", unit="usd",
                                 value="40" if name == "cash" else "34"))
    assert inspect(data)["cash_less_equity_usd"] == 6


def test_acquisition_movement_retains_full_namespace():
    data, add = facts()
    data["rows"][0]["value"] = "8"
    add("IncreaseDueToAcquisition", 1, namespace="{http://example.org/2025}")
    row, = inspect(data)["awards"]
    assert row["difference_shares"] == -1 and row["difference_if_included"] == 0
    add("IncreaseDueToAcquisition", 1, namespace="{http://other.org/2025}")
    assert inspect(data)["awards"][0]["difference_if_included"] is None


def test_grant_only_line_is_never_merged_into_the_reported_balance():
    data, add = facts()
    ns = "{http://fasb.org/us-gaap/2025}"
    data["contexts"]["year"]["axes"][0][-1] = ns + "RestrictedStockMember"
    data["rows"][0]["value"] = "8"
    data["contexts"]["other"] = dict(data["contexts"]["year"], axes=[
        [*data["contexts"]["year"]["axes"][0][:2], ns + "PerformanceSharesMember"]])
    add("GrantsInPeriod", 1, "other")
    def restricted():
        return next(x for x in inspect(data)["awards"] if x["member"] == ns + "RestrictedStockMember")

    row = restricted()
    assert row["difference_shares"] == -1
    assert row["separate_grant_candidate"]["difference_if_combined"] == 0
    add("VestedInPeriod", 1, "other")
    assert restricted()["separate_grant_candidate"] is None
