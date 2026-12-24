# Annual claim review at 7280434

23 December 2026 · [Reviewed revision](https://github.com/prashsub/AccountingForValuation/commit/7280434c36da6ba414ca4a67a0bb00f84062a4e4) · [Issue 5](https://github.com/prashsub/AccountingForValuation/issues/5)

**Disposition.** Retain the extraction and signed attribution work. Withhold panel valuations. Proceed with the scoped evidence work in the [queue](../../../BACKLOG.md). The [published panel](../../BENCHMARK.md#annual-evidence-adapter) has four dates with independently checked share and equity movements, two dated closes and zero complete claims. The private panel, installed wheel and quote checks were not independently replayed here. The review covers published code, offline tests and the public statements linked below.

## What actually blocks the annual path

1. In [Ledger.reconcile](../../../valuation/annual_adapter.py#L267-L306) any nonzero lease interest requires `lease_inside` and `lease_outside`. Neither has a producer. The adapter can accept a directly tagged minority interest. Its review object covers scope and split only. [Admission and normalization](../../../valuation/annual_feed.py#L138-L236) reject missing fields and separately require zero payable. Even complete source notes cannot get a nonzero lease or payable through this adapter today. This finding is specific to the annual inventory path.
2. Annual scope review is checked at staging. Reopening a staged document via `admission` checks only a matching source key for that review. A truncated review passes that gate in isolation. The remaining accounting checks still run. Missing total equity or outside lease interest alone yields generic advice. Preserve the full set of blockers and redact private references.
3. `parent_balance` compares consolidated net assets to parent equity. A difference can represent another owner's interest. Likewise pretax less tax and parent income may have different scopes. Tie consolidated amounts first, then reconcile attribution separately. Do not use these residuals to manufacture ownership balances or clear the single-claim policy.

## Public filing checks

Amounts below are USD millions at disclosed precision. Use the links as independent controls. Never load this table as valuation inputs. Each filing must pass its own evidence checks at the relevant cutoff.

### Microsoft

[2025 annual](https://www.sec.gov/Archives/edgar/data/789019/000095017025100235/msft-20250630.htm) · [2026 annual](https://www.sec.gov/Archives/edgar/data/789019/000119312526323660/msft-20260630.htm) · [2025 September quarter](https://www.sec.gov/Archives/edgar/data/789019/000119312525256321/msft-20250930.htm) · [2026 September quarter](https://www.sec.gov/Archives/edgar/data/789019/000119312526436133/msft-20260930.htm) · [2025 index](https://www.sec.gov/Archives/edgar/data/789019/000095017025100235/0000950170-25-100235-index.htm) · [2026 index](https://www.sec.gov/Archives/edgar/data/789019/000119312526323660/0001193125-26-323660-index.htm)

| Observation | FY2025 | FY2026 |
|---|---:|---:|
| Note 2 common numerator, equal to face net income | 101,832 | 133,749 |
| Stockholders' equity statement, declarations as positive magnitudes | 24,677 | 27,034 |
| Note 15, current-year declaration totals | 24,678 | 27,035 |
| June declaration in that year's note, included in current liabilities | 6,170 | 6,759 |
| Following September quarter, common cash dividends paid | 6,169 | 6,757 |
| Finance lease interest in lease note | 1,417 | 2,547 |

**Common income.** Accept Note 2 as direct evidence of the basic numerator when anchored to its actual row, unit, period and class. A shared tag with face net income can have two explicit presentation roles. Preserve each locator and the shared fact identity. Equality alone is insufficient. Preferred securities held as investments tell us nothing about preferred claims issued. Require distinct support for total equity, noncontrolling interests and senior claims.

**Distributions.** The FY2026 comparative column changes the June 2025 amount from 6,170 to 6,168 and the FY2025 note total from 24,678 to 24,676. The equity statement stays at 24,677. The note-minus-equity difference changes sign. Freeze the original at the first cutoff. The later comparison is a distinct observation. The cause remains unresolved. The September quarter cash total is a useful independent control, insufficient on its own to establish event-level settlement or a period-end balance. Do not plug or label this rounding.

Use the equity amount for its own roll. Keep declaration, entitlement, balance and cash settlement separate. Tie opening payable plus recognized obligations and documented changes less settlements to closing payable on a common scope. Track subsequent events and price entitlement through cutoff. If a declared obligation is already in liabilities, isolate it from operating liabilities before treating it as a financial deduction. Settlement reduces cash and the corresponding obligation together. Never charge equity twice. Reuse the [Costco work](../../CASE.md) where the evidence matches. A nonzero payable stays outside the current production policy pending review of an actual reconciled bridge.

**Lease interest.** Both management discussions connect finance lease interest to interest expense. Neither supplies a complete numeric location split in the reviewed evidence. Reconcile recognized expense, capitalization and allocation separately from cash paid. Under the existing operating convention subtract only the expensed portion outside operating income. Require disjoint, nonnegative components that explain the same total and liability scope. Where only the total is known, show the existing endpoint sensitivity only if its assumptions are supported and explicit. Do not promote it to a point valuation, price verdict or passing date.

### Texas Instruments

[2024 annual](https://www.sec.gov/Archives/edgar/data/97476/000009747625000007/txn-20241231.htm) · [2025 annual](https://www.sec.gov/Archives/edgar/data/97476/000009747626000059/txn-20251231.htm) · Earnings per share reconciliation.

The two-class allocation to participating RSUs explains the full historical difference. Basic common earnings are 4,799 − 24 = 4,775 and 5,001 − 28 = 4,973. Preserve net income in the reported equity roll. Record the allocation once in the EPS bridge. Weighted basic and diluted shares have separate roles from ending shares. The allocation is neither a payable nor a recurring haircut to enterprise value. Require a reviewed forecast and claim allocation for participation rights, vesting, settlement and dilution before valuing this class. Keep this as a real negative control for the single-claim model.

## Independent checks

At the reviewed revision, 331 application and planner checks and 11 prior independent cases passed. The new [acceptance cases](acceptance_cases.py) run explicitly with `python -m pytest -q docs/reviews/7280434/acceptance_cases.py`. One vintage selection control passed. Three checks failed as reproduced above, one for truncated review and two for field recovery. The selection check covers filing metadata only. Prove the actual within-filing comparative and immutable original with pinned evidence during implementation.

Keep this archive immutable. Record results in [progress](../../PROGRESS.md). No changes to financial defaults, new collection, holdout opening or issue closure are authorized by this review.
