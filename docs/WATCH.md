# Annual watchlist · local research

## Assessment contract

[ADR 004](ADR-004.md) describes the boundary. The Python entry point accepts an already resolved, reviewed annual snapshot. See [the contract fixture](../tests/test_assessment.py) for a complete example. This is an opt-in experiment. Existing case, scan and replay readers remain separate.

```python
from valuation import assessment
view = assessment.evaluate(request, directory)
pinned = assessment.read(directory, view["id"])
assert pinned == assessment.decode(assessment.encode(view))
html = assessment.render(pinned)
```

Use `valuation show ID --out DIRECTORY` for the same JSON. Keep the directory private. Local access relies on filesystem permissions. An identifier carries no authority. There is no server, user management or external delivery.

- `Request` pins symbol, issuer, common claim, public cutoff in New York, filing reference, snapshot and judgments, forecast terms, method and policy versions and optional raw USD quote. The engine expects USD millions and shares in millions. The closing denominator sets the per-share comparison. Weighted averages supply the EPS sensitivity. Policy `annual-flat-1` carries the two-year zero-growth operating experiment from [M8](CASE.md) to the cutoff and stresses the central rate by two points either way. The implied amount is constant annual after-tax operating income conditional on the rate and cash bridge.
- `assessment-1` carries unrounded decimal strings from the engine, explicit units, ISO dates and an end-of-day timestamp. Missing values are null. Read applicability, stable reason and recovery text before comparing observations. A valid forward result can lack a price. Only an eligible raw close on the requested session can drive a premium or an inverse result.
- Keep original observations, private notes and provider identifiers outside the display schema. Non-synthetic requests require explicit permission for estimates and separately for price-derived fields. Lack of permission withholds those results. Local permission to view a quote does not imply redistribution rights. Never publish private outputs. Unknown schemas and modified records fail closed.
- The request, forward calculation, attempt and display have separate identifiers. The forward key excludes price. Attempt timestamps and diagnostics live separately. Reopening a view reads its pinned bytes without rerunning today's engine. Treat this as a single-writer store. Preserve the directory with its matching code. Test changes in a separate directory and revert by reopening the original with the original wheel. No migration of earlier stores is required.
