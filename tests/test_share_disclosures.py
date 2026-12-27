"""Parser boundaries for literal negatives observed on filed share disclosures."""

import pytest

from valuation.share_disclosures import literal


@pytest.mark.parametrize("year", ["2020-02-12", "2022-02-16"])
def test_explicit_no_shares(year):
    namespace = "http://www.xbrl.org/inlineXBRL/transformation/" + year
    assert literal("no", "fixed-zero", namespace, None, "6")
    assert literal("No", "fixed-zero", namespace, None, "0")
    assert not literal("no", "zerodash", namespace, None, "0")
    assert not literal("no", "fixed-zero", namespace + "x", None, "0")
    assert not literal("no", "fixed-zero", namespace, "-", "0")
    for other in ("", "0", "—", "none", "no more", "not applicable"):
        assert not literal(other, "fixed-zero", namespace, None, "0")


def test_shared_word_requires_each_nested_transform():
    from xml.etree.ElementTree import Element

    from valuation.inline_inventory import IX, NIL
    from valuation.share_disclosures import word

    class Node(Element):
        nsmap = {"ixt": "http://www.xbrl.org/inlineXBRL/transformation/2020-02-12"}

    outer = Node(IX + "nonFraction", format="ixt:fixed-zero")
    inner = Node(IX + "nonFraction", format="ixt:fixed-zero")
    inner.text = "no"
    outer.append(inner)
    assert word(outer)
    inner.set(NIL, "true")
    assert not word(outer)
    inner.set(NIL, "false")
    inner.set("format", "ixt:zerodash")
    assert not word(outer)
    inner.set("format", "ixt:fixed-zero")
    inner.tag = IX + "exclude"
    assert not word(outer)


def test_share_only_review_cannot_match_a_forecast():
    from valuation.operating_estimate import match
    from valuation.share_disclosures import PROOF

    for name in ("vesting-proxy", "net-delivery", "treasury-proxy", "combined-replacement"):
        assert not match(PROOF, name)
