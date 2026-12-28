import pytest

from valuation.promotion import affected, authorize


def test_no_local_approval_or_quote_invalidation():
    with pytest.raises(ValueError):
        authorize({"reviewer": "writer", "status": "approved"})
    uses = {"earlier": ["rule", "mapping"], "unrelated": ["other"]}
    assert affected(uses, ["quote"]) == []
    assert affected(uses, ["mapping"]) == ["earlier"]
