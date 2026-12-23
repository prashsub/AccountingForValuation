# Independent review of e38018f

The [review](AFV-Independent-Review.md) describes the implementation before the four repairs. The [original acceptance tests](https://github.com/prashsub/AccountingForValuation/blob/d5e2b07d6a810b7f54bcb7b2ed634d4075a9caa4/docs/reviews/e38018f/test_afv_review.py) remain available at the reviewer's commit.

The [active regression suite](../../../tests/test_afv_review.py) is the single executable copy. Keeping it under tests avoids duplicate module imports during repository-wide pytest collection. Run it from the repository root with the project and test dependencies installed.

```shell
python -m pytest -q tests/test_afv_review.py
```

See [the version and cutoff decisions](../../ADR-001.md) and [additional boundary tests](../../../tests/test_evidence_history.py) for the implementation response.
