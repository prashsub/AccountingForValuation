from valuation.pattern_match import choose


def test_competing_versions_are_not_precedence():
    log = [{"rule": k, "reasons": []} for k in ("shared", "local")]
    assert choose(log)["selected"] is None
    assert choose(log[:1])["selected"] == "shared"
    assert not choose([])["selected"]
