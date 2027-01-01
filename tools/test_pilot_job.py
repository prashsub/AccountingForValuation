import pytest
import pilot_job as job


def test_market_data_and_local_answers_are_excluded():
    for name in ("fact_price", "fact_comparison", "fact_change", "fact_book_case", "fact_valuation"):
        with pytest.raises(ValueError):
            job.check_names(set(job.INPUTS) | {name})
    with pytest.raises(ValueError):
        job.check_names(set(job.INPUTS) - {"fact_snapshot"})


def test_probe_rejects_a_success_for_another_run():
    expected = {"token": "a", "count": 9060}
    with pytest.raises(ValueError):
        job.match(expected, dict(expected, token="b"))
    with pytest.raises(ValueError):
        job.match(expected, dict(expected, count=9059))
    job.match(expected, dict(expected))
