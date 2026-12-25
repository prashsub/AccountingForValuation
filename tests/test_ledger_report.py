import json

from valuation.ledger_report import html


def test_report_preserves_gaps_and_escapes_input():
    value = dict(
        schema="ledger-review-1",
        rows=[
            dict(
                symbol="</script>",
                cutoff="2025-12-19",
                status="withheld",
                issues=[dict(reason="alias", next="Check listing")],
            )
        ],
    )
    text = html(value)
    assert "Check listing" in text and "&lt;/script&gt;" in text
    assert json.loads(text.split('id="data">')[1].split("</script>")[0]) == value
