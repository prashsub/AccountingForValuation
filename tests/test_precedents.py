from valuation.precedents import evaluate


def test_no_authority_from_free_form_or_uncited_answers():
    assert evaluate(None, {}, {"operation": "run code"}, latest=None)["state"] == "unsupported"
    assert evaluate(None, {}, {}, latest=None)["state"] == "insufficient evidence"
