# Independent review of M14

24 December 2026 · [Reviewed revision](https://github.com/prashsub/AccountingForValuation/commit/a85733e3fa10dc5d50a51c667f51219572d43d93) · [Independent controls](acceptance_cases.py) · [Implementation queue](../../../BACKLOG.md)

**Disposition.** Retain the experimental Microsoft estimates. M11-08 remains open. The original numerical cases reproduce. A new filing-history withdrawal fails. The implementation team reported a successful [private replay](../../BENCHMARK.md#restricted-replay), including event withdrawals, revocation, reversal and threshold checks. This reviewer could not independently inspect private manifests, source rights, claim instruments, receipts or the original replay. Successful calculation cannot certify those inputs. Keep M14-03 and M9B-04 blocked. No evidence of an actual omitted Microsoft filing was established here.

## What reproduced

The five commits after 095a5a8 passed 400 application cases from source and 400 against a newly built isolated wheel. All 18 planner tests and the 41 earlier independent checks passed. The [new suite](acceptance_cases.py) adds four passing financial controls and one failing history control on both source and wheel. Run `python -m pytest -q --import-mode=importlib docs/reviews/a85733e/acceptance_cases.py`. Preserve the failing assertion when repairing the reader.

| Public arithmetic, USD per share | December 2025 | December 2026 |
|---|---:|---:|
| Base, five explicit years and five years of fade | 106.49 | 133.52 |
| Ten explicit years followed by expiry | 136.67 | 166.25 |
| Additional value versus base | 30.18 | 32.73 |
| Year-six business residual growth on that finite path | 11.66% | 9.51% |

The direct calculation uses geometric earnings, retained capital, cash distributions, closing book and the existing financing schedule, including runoff after year ten. The new tests also invert the finite value as an algebraic target and reconstruct its premium with a long discounted sum. No market series is in this archive. Comparing the two paths changes both reinvestment duration and terminal treatment. The higher first-year growth in the finite path does not justify the same growth forever.

The assumed replacement volume stays fixed while cost per share scales with earnings. A repeated offset to issuance and separate tax withholding are judgments. So are the financing reserve through maturity, reset proxy, incremental return midpoint and fade period. The implementation keeps the flows separate. The review supports arithmetic consistency under these choices only. Keep the operating proof, annual reports and matched decision-date screens separate.

## Filing coverage defect

[SEC submissions documentation](https://www.sec.gov/search-filings/edgar-application-programming-interfaces) distinguishes the recent block from older files with filing date ranges. [Event selection](../../../valuation/forecast_bridge.py) reads only `filings.recent`. [Claim review](../../../valuation/common_book.py) also builds its amendment list from that block. A withdrawal probe removed all recent entries and left an unavailable file covering the October–November offering window. The event helper returned an empty list instead of requiring that history. This isolates the search function. It does not demonstrate that the full application accepted an incorrect valuation. Recomputing an identical restricted list cannot prove that its source covered the full period.

Check every applicable interval from the effective instrument through the opening and closing dates, then through the decision cutoff where relevant. Verify the source vintage separately. Guard the private MSFT replay and all subsequent issuers. A missing relevant page must withhold affected conclusions. An older, disjoint page alone should not block them.

## Why the second issuer stalled

The [CAT and CVX evidence](../../BENCHMARK.md#annual-anchor-attempts) supports parent equity and gross share movement checks. Neither establishes which holders have the economic rights. CVX needs the historical and revised charter, security description, employee trust treatment and separation of acquisition shares from recurring awards. CAT needs its charter, security description, preferred allocation, dividend equivalents, vesting and settlement analysis. Trace amendments, split basis and unissued versus outstanding claims at both endpoints for each company. The five linked accessions are leads. They may leave material questions unanswered.

There is a second, independent barrier. The [current workflow](../../../valuation/earnings.py) attempts a claim inside the existing history path, before [portable evidence](../../../valuation/field_audit.py) adds additional common earnings. The [annual inspector](../../../valuation/annual_anchor.py) discovers links and ties movements, always adds a review gap on this path and always renders a withheld conclusion. It has no transition to annual claim review or forecasting. The existing [forecast runner](../../../valuation/common_forecast.py) requires the dated stub and specific award and financing treatments. Existing [event review](../../../valuation/event_evidence.py) expects a plan event. Adding five documents cannot by itself produce a second valuation.

Feed both statement routes into one versioned evidence boundary before allocation. Separate reported book, economic participation, annual forecast and price-date events. Prove a positive allocation control on existing supported evidence, keep competing interests visible and permit an honest missing-evidence result at any step. Avoid both a blanket waiver and a mandatory quarterly bridge for fiscal-end research. Keep [ADR 009](../../ADR-009.md) in force.

## What normalization saved

The [implementation benchmark](../../BENCHMARK.md#normalized-statement-execution) reports 18 net asset, 12 cash after investing and eight attributed parent income matches. It reports 103,498,883 versus 9,754,123 logical bytes read after staging, a 90.6% reduction across differently scoped commands. The narrow reader still needs the staged feed and export. Two cases load entire inventories. The broader benchmark performs additional work. There is no equivalent measured saving for complete valuation or analyst effort. Private counts were not independently rerun here.

[Statement-first execution](../../../valuation/statement_first.py) is a useful separate command. The annual valuation workflow still restores the original ledger. The next comparison should measure the same outputs with the same starting artifacts and track where downstream code actually consumes provider observations. Keep direct, corroborated, vetoed and fallback fields distinct.
