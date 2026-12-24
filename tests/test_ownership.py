from valuation.ownership import tie


def test_parent_components_cannot_substitute_for_claim():
    # USD millions, 2026 and 2025 year ends, combined and treasury presentations
    assert tie([117406, 328265, -3284], 442387)
    assert tie([0, 1741, 4511, 52236, -85, -42130], 16273)
    assert not tie([117406, 328265], 442387)
    assert not tie([None, 1741, 4511], 16273)
