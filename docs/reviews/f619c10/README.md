# Independent financial review of f619c10

23 December 2026 · [Reviewed code](https://github.com/prashsub/AccountingForValuation/commit/f619c1041be44819c5a34a80ce0bdc09cdd4979d) · [Issue 5](https://github.com/prashsub/AccountingForValuation/issues/5)

**Disposition.** Accept the scoped M9B-09 through M9B-11 repairs. Maintain the M9B-04 block. The [reported panel](../../BENCHMARK.md#bounded-retry-after-annual-review) still has zero eligible dates. No new evidence authorizes an investment verdict. Proceed with two opt-in research outputs under [ADR 007](../../ADR-007.md). Keep the original panel, PG holdout and pricing permissions intact.

I compared four implementation commits with bae9ce1 and reran 322 application checks, 17 planner checks and 15 archived cases. All passed. The three previous failures are fixed. I verified the primary annual disclosures and exercised the existing equity arithmetic separately. I did not rerun Windows-only installation, private source mutations, panel feeds, market manifests or stored reports.

## Accounting decisions

- **Distributions.** Retain the equity declaration for the reported equity roll and keep each revision in its own vintage. An aggregate quarterly payment cannot establish each event or the year-end payable. Approve the conservation test for a supported settlement. Isolate the obligation from operations once, then reduce cash and the liability together. The current data do not prove the amount, settlement or price entitlement. Do not apply a second deduction or substitute an estimated zero.
- **Leases.** Keep the liability in operations under the current convention and subtract only expense outside operating profit. Total interest and payments do not determine that amount. The existing all-expensed endpoints are sensitivities only. [validate_components](../../../valuation/annual_checks.py#L213-L230) is an exclusion check. It provides no positive allocation path. Revisit on disjoint, period-matched expense location evidence. An equity earnings reference uses after-interest earnings and requires no second lease deduction.
- **Participating claims.** Accept the two [Texas Instruments](https://www.sec.gov/Archives/edgar/data/97476/000009747626000059/txn-20251231.htm) historical bridges. Preserve net for the reported roll and common earnings for basic EPS. Defer a forecast of participation until vesting, dividend equivalents, allocation, settlement and dilution reconcile without duplication. Exclude these records from the simple equity experiment. Historical allocations alone cannot establish a future allocation percentage.
- **Ownership.** A positive parent component tie is worth reporting. It cannot establish that there are no senior, temporary or noncontrolling claims. Retain unknowns. The common EPS row proves a historical flow. It cannot certify that every dollar of reported stockholders' equity belongs to today's common share.

## Independent numerical controls

[Microsoft FY2025](https://www.sec.gov/Archives/edgar/data/789019/000095017025100235/msft-20250630.htm) and [FY2026](https://www.sec.gov/Archives/edgar/data/789019/000119312526323660/msft-20260630.htm). Use each original balance sheet, stockholders' equity statement and Note 2. Millions of USD and shares except per-share amounts.

| Check | FY2025 | FY2026 |
|---|---:|---:|
| Common capital + retained earnings + signed AOCI | 109,095 + 237,731 − 3,347 | 117,406 + 328,265 − 3,284 |
| Reported stockholders' equity | 343,479 | 442,387 |
| Common earnings | 101,832 | 133,749 |
| Basic weighted shares | 7,433 | 7,429 |
| Basic EPS | 13.70 | 18.00 |
| Period-end shares | 7,434 | 7,427 |

[Six explicit arithmetic checks](acceptance_cases.py) passed with `python -m pytest -q docs/reviews/f619c10/acceptance_cases.py`. The existing single-year residual model, distribution bridge and two-year formula agree with direct capitalization at three research rates. The denominator change is measurable in both periods. These are public test oracles only. Never load them into the adapter. The identity cancels book value, so agreement offers no evidence that book ownership is correct. The same assumption feeds every calculation.

The FY2026 management discussion identifies material gains on an investment and prior-year losses. This is a reason to challenge persistence. Keep disclosure timing intact. Do not revise an earlier forecast using later explanations, mechanically strip investment results or present a repeated reported number as sustainable earnings.

## Next decision

Show the precise evidence supporting each research output and the remaining reasons the operating assessment is withheld. Require a separate tally for each. Bring back the smallest remaining evidence gap for the full model, together with actual source locators and a proposed test. No unchanged retry.
