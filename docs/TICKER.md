# Single-ticker research

[ADR 011](ADR-011.md) permits a conditional annual estimate for local research. This is a narrow, analyst-assisted presentation. The filing must show common capital, retained earnings and OCI, fully traced movements including awards, and an attributable common numerator. A separate participating allocation stops the per-share calculation. Positive evidence supports the reported presentation only. Open charter, event and plan history prevents verification.

## Private setup

Install the wheel per [README](../README.md) and the existing optional inline dependency (`python -m pip install --no-index --find-links $wheelhouse lxml==6.2.1` in the tested Python 3.12 environment). No acquisition command runs. Use a private folder outside the checkout. Restrict access to the operator and keep it out of synchronization and publication.

Set `$env:AFV_PROFILE` to an absolute JSON file path or use `--config FILE`. In the same environment run

```powershell
valuation evaluate MSFT --as-of 2025-12-19
valuation evaluate MSFT --as-of 2026-12-18
```

The private JSON object has these keys. Resolve absolute paths once on the local machine.

- `annual` points to the permission-bearing annual feed with no quotes. `manifest` points to the matching digest-named development manifest beside the source objects. `inventory` points to the inline inventory directory. `reviews` points to the scope map. `terms` points to the pinned instrument review beside its source objects. Use the same annual inputs as [the evidence workflow](IMPLEMENTATION.md). Keep each original document, manifest and observation time. Instrument citations are rechecked against the linked charter and securities description. No use of the affected amendment search or an earlier assessment's eligibility.
- `output` names a dedicated directory for private reports and the local history store. `profiles` is an array. For each reviewed filing copy `symbol`, `issuer`, `security` (security_id), `accession` and `source` (normalization.proof.source) from the annual row. Set `year_end` to MM-DD, `since` to first availability and `through` to the covered cutoff. A matching manifest and feed row at exactly the requested cutoff are still required. Reject overlapping windows at selection.
- Set `mapping` to the verified local concept names for `book`, `income` and `shares`. These assertions can narrow the native reader. They cannot override conflicting facts. Describe assistance and thesis in `assistance` and `rationale`. Use `version` annual-screen-1 and `basis` reported. The three `cases` named bear, base and bull each require numeric `rate`, `retention` and `incremental` as fractions. No assumed price, target value or investment rule.
- Revalidate any new accession. Revert by restoring the previous private profile and receipts. Stop using evaluate to return to earlier workflows. No conversion of earlier records or change to their methods.

## Economics

The first experiment anchors at fiscal close. Begin with reported common earnings after compensation. Each year retain the chosen share of earnings and add the incremental return on those funds to next year's earnings. Net distributions equal earnings less investment. Share count stays fixed assuming replacement at expense. After five years pay the hurdle on final book plus the last residual each year. The shared kernel discounts annual residuals and that flat residual perpetuity, then adds opening book. Distribution parity uses the same terminal economics. This simple stress does not establish sustainable growth, verified class economics or a decision-date value.

## Inherited controls

Both installations at ec3dd0e reproduced 410 application passes and 25 planner tests passed. The nine independent files passed 50 cases and failed three in `docs/reviews/a3d1fcf/acceptance_cases.py`, as at 793145e.

- `test_incorporated_accession_is_independent_of_page_partition[2025-12-19]` and `test_incorporated_accession_is_independent_of_page_partition[2026-11-07]` lose the July 2024 filing date when the linked accession falls outside the recent block.
- `test_unreviewed_amendment_cannot_disappear_on_spacing_change[ 5.03 ,9.01]` misses the required FilingGap because the spaced token escapes the amendment filter.

M16 remains paused. The original cases are unchanged. The indicative route cannot establish completeness of amendments or events.

## Reuse and uncertainty

Request `--level screening`, `fundamental` or `deep`. Only screening is currently achievable on this route. Unverified economics, amendments and intervening events remain explicit. The purchase consumer rejects the provisional schema, including after JSON round trips.

For the dated bridge supply `facts` and `submissions` for this issuer, `interim` for the pinned quarterly primaries and `market` for the private, terms-controlled market manifest. In each dated profile enter the reviewed Q1 accession as `quarter` and the decision date as `distribution_scope` only for the regular calendar verified through that date. Both filed payable schedules and the current quarter must validate. Use the sixth month after fiscal close only. The model values a continuing share, with repurchases included in economic net payout. The first payment settles a liability outside the opening book. Carry the annual ex-payable value at each nominal hurdle using actual days over 365, less the payment on the new declaration carried from its payment date. This is a constant-thesis roll, conditional on no other entitlement change. Leave out the market path for a quote-free run.

Quantify the declaration difference within reported precision and purchases versus cash and withholding using the note's displayed precision. Charge their absolute differences jointly to value once in either direction alongside book rounding. Stress the reported share precision and every outstanding nonvested award settling without proceeds, avoiding overlap with the EPS increment. These are conditional accounting stresses, not outer limits on legal risk or business performance. The entire price comparison must survive the intervals. At a possible crossover withhold direction.

For a reversible forecast exception, add `revision` to the selected profile with `replaces` equal to `valuation.history.digest(original_profile)`, matching `accession` and `through`, a new `rationale` and replacement `cases`. Remove that member to reverse. Keep versioned copies privately. On every run recheck original evidence, permissions, scope and affected assumptions. Only the selected profile enters the forward key. DuckDB caches projections separately from comparisons. Rerun the command to refresh a local report after any change. Static files are private snapshots and cannot revoke copies already exported.

## Read the report

Open the same-date HTML in the configured output directory. The adjacent JSON is its source. The CLI shows the effective date, range, market context and both paths. With no permitted quote the comparison is absent. With no eligible bridge the headline falls back to the fiscal date. With no defensible proxy the command writes the gap and returns 2. A failed configuration or write is a command error. Check the exit code before using the files.

The isolated effect changes one input across the profile's bear and bull settings with other inputs at base. Effects need not add to the scenario spread. Expand the fiscal paths for the residuals and distributions and the last panel for exact values and locators. The changes section compares the last distinct successful snapshot at this date or the closest earlier available date. An unchanged rerun preserves that original comparison. Later filings cannot become the prior for an earlier run. No private quote, source path, extracted evidence or report ships with the package.
