import pytest

from valuation.local_list import entries, resolve

DATE = "2025-12-19"


def listing(**changes):
    return dict(
        dict(
            aliases=["DEMO", "EXAMPLE"],
            issuer="example",
            venue="test",
            instrument="share",
            claim="ordinary",
            since=DATE,
            through=DATE,
            source="example directory",
            reviewed=True,
        ),
        **changes,
    )


@pytest.mark.parametrize(
    "text",
    [
        "",
        "   ",
        "demo\nDeMo",
        "demo,12",
        "D..A",
        "A\n\nB",
        '{"batches":[[]]}',
        '{"batches":[[false]]}',
        "A\tB",
    ],
)
def test_local_input_boundary(text):
    with pytest.raises(ValueError):
        entries(text)


def test_local_identity():
    batch = entries('{"batches":[["Demo"],["other.X"]]}')
    assert batch == [(1, "Demo"), (2, "other.X")]
    assert entries("Demo\nother.X\n") == [(1, "Demo"), (1, "other.X")]
    assert entries("Demo/B") == [(1, "Demo/B")]
    a = listing()
    b = listing(aliases=["OTHER.X"], claim="preferred")
    rows = resolve(batch, [a, b], DATE)
    assert [r["identity"] for r in rows] == [a, b]
    assert resolve(batch, [a, listing(venue="another")], DATE)[0]["status"] == "ambiguous"
    assert resolve(batch, [a], "2025-12-20")[0]["status"] == "unresolved"
    assert resolve(batch, [listing(reviewed=False)], DATE)[0]["status"] == "unresolved"
    with pytest.raises(ValueError, match="alias"):
        resolve(entries("example\ndemo"), [a], DATE)


def test_private_receipt_review(tmp_path):
    from valuation.bulk_close import audit, import_export

    slot = dict(symbol="DEMO", security="example", date=DATE, receipts=[], reason="missing")
    index = import_export(
        dict(schema="close-export-1", universe={"DEMO": "example"}, dates=[DATE], attempts=[slot]),
        tmp_path,
    )
    assert audit(tmp_path, index, {}) == [
        {
            "session": DATE,
            "security": "example",
            "tier": "D",
            "reason": "No receipts. Review availability and rights.",
        }
    ]
    with pytest.raises(ValueError):
        audit(tmp_path, index, {"policy": "ignore"})

def test_separate_claim_and_issuer_coverage():
    from valuation.local_study import score

    rows = resolve(entries("Demo\nOther\nMissing"),
                   [listing(), listing(aliases=["OTHER"],claim="second")],DATE)
    result = score(rows)
    assert result["requested"] == 3 and result["issuers"] == 1
    assert result["identified"] == 2 and result["tiers"]["D"] == 3
    assert result["growth"] == result["full"] == result["anchors"] == 0
