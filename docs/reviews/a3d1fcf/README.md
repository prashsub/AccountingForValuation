# M15 independent review

24 December 2026 · [Reviewed commit](https://github.com/prashsub/AccountingForValuation/commit/a3d1fcfffd0a2a1029363da6332291887cd29939) · [New regression cases](acceptance_cases.py) · [M16](../../../ACCEPTANCE.md#m16-restore-evidence-and-test-transfer)

**Disposition.** Accept the original history withdrawal repair. Preserve both historical Microsoft experiments for replay only. Current coverage is zero eligible intrinsic valuations and zero new purchase screens. Keep M11-08 open. The fiscal arithmetic is reproducible. Eligibility still depends on evidence, and the independent reviewer has not inspected the restricted local sources or replay. M14-03, M15-03 and M9B-04 stay blocked under their existing criteria. Leave the M13 freeze and PG untouched.

## Verification

All four commits after c5d5a8c were reviewed. Source and isolated wheel each passed 410 application tests and the 46 prior independent cases. The planner passed 18 tests. Seven additional independent cases give **50 passed and three failed** across the expanded archive, identically on source and wheel. Run `python -m pytest -q --import-mode=importlib docs/reviews/a3d1fcf/acceptance_cases.py` before repair.

- Two tests reconstruct both fiscal years with the earlier public observations and reported annual book and shares. Under the existing hurdle-only arithmetic control, the discounted dividends plus stationary closing book and explicit residual tails matched all 18 combinations of year, hurdle and continuation within USD 0.000000000001 per share. This exercise supplies no economic thesis or eligible estimate.
- The full history search found the older records, excluded later information, refused a removed page and recovered after restoration. The ordinary omitted-amendment control also passed.
- Two parameterizations of the incorporated document lookup and one whitespace alteration failed. The metadata exercises vary the partition and formatting of real public rows. They do not claim the SEC actually presented either variation for these issuers.

The private coverage counts, byte totals, restricted evidence, browser checks and original replay remain implementation-reported. No new financial material is supplied by these tests.

## What the two Microsoft filings say

| Evidence | Independent interpretation | Consequence |
|---|---|---|
| [July 2023 Form 8-K](https://www.sec.gov/Archives/edgar/data/789019/000119312523181341/d288670d8k.htm), item 5.03, [exhibit 3.2](https://www.sec.gov/Archives/edgar/data/789019/000119312523181341/d288670dex32.htm) | Bylaws effective July 1 covering proxy card color, meeting authority, nominations and shareholder lists. | Classify as governance for review. The summary identifies no change to distributions or liquidation participation. Confirm the actual terms against the prior instrument and bind the disposition to both endpoints. |
| [September 2025 Form 8-K](https://www.sec.gov/Archives/edgar/data/789019/000119312525225125/d863209d8k.htm), [filing index](https://www.sec.gov/Archives/edgar/data/789019/000119312525225125/0001193125-25-225125-index.htm) | A director declined reelection for personal reasons and remained in service until the annual meeting. | Retain the September 30 filing in the October 1 information set. It reports no new stock plan, grant or change in common cash flows. Review the specific document independently of the later plan vote. |

These are public review leads, never acquisition authority or verified local receipts. Do not waive all items 5.02 or 5.03. The earlier charter history needs the declared overlapping submissions page. Verify page names and coverage against the actual bound index. December 2026 also needs evidence covering the last days of the search. A fresh index may establish a new, separately identified retrospective assessment. It cannot prove when an old import was retrieved. Apply the original availability rules and keep the original vintage immutable. If new candidates appear, enumerate them and withhold only affected outputs.

## Findings for implementation

1. **Older incorporated instruments.** [Annual leads](../../../valuation/annual_evidence.py) starts at the earliest recent filing, which excludes an older document even when [the history reader](../../../valuation/filing_history.py) can load it. The portable snapshot additionally creates a submissions object without the page catalog. The new cases fail with both a cutoff before the recent block and one after it. Resolve the exact accession through the bound history, preserve availability and fail closed on missing or conflicting receipts. This is especially relevant to CVX. A revised charter after opening also needs a transition between instruments. Changing the opening date test alone is unsafe.
2. **Amendment filtering.** A space around 5.03 in the July record makes a missing review appear complete. Normalize individual item tokens for comparison or reject ambiguous encodings. Preserve the raw evidence. This is a robustness finding, with no demonstrated effect on either actual Microsoft vintage.
3. **Event classification.** In [event review](../../../valuation/event_evidence.py), director review currently runs only together with votes and a recast when an offering is present. The September 2025 event stands alone. A receipt alone cannot clear that path. Require a source-bound disposition per event independent of co-occurring filings. Do not force a financing or plan event for ordinary governance. Keep existing adverse plan and issuance controls.
4. **Fiscal applicability.** [Annual settlement](../../../valuation/settlement.py) expects a particular new-share note, purchase plan table and withholding presentation. [Fiscal inputs](../../../valuation/fiscal.py) require positive values for nearly every flow and one specific award treatment. Preserve these limits for the existing method. Route other documented settlement types separately, especially treasury reissues and acquisition shares. A missing input alone never proves a zero amount or inapplicability. Keep fiscal earnings and reported rights visible if forecasting is unsupported.

## Provider decision

The [same-output comparison](../../BENCHMARK.md#equivalent-annual-execution) retained 18 full reconciliations, added nine reads and 2,417,997 bytes (2.42% over the original 99,812,945), and unlocked no dates. The original ledger precedes provider lookup in [the annual workflow](../../../valuation/earnings.py). Ten dates with no supported earnings role never reach the reader. Among the other eight it corroborates 28 of 36 roles. The prior 90.6% reduction compared differently scoped commands and does not apply here.

Keep the adapter optional for corroboration. Do not expand the duplicate path or claim extraction savings. Target the most common unsupported EPS presentation using existing local filings. Only revisit default provider selection with measured improvement on equivalent work, including unassisted coverage and false acceptances. This comparison cannot establish how an independent normalized vendor feed would perform.
