# Independent review of the first common-equity forecast

24 December 2026 · [Reviewed revision](https://github.com/prashsub/AccountingForValuation/commit/4c6328461a8279931d6b35247a47a86ace07651f) · [Issue 3](https://github.com/prashsub/AccountingForValuation/issues/3) · [Checks](acceptance_cases.py)

**Decision.** Retain the experimental calculations and the original snapshots. The first model is useful for research. A material event can currently pass without evidence of its economic effect. Hold the new purchase workflow until event review, forecast assumptions and both dated comparisons are supported. The September 2026 estimate is retrospective. The two anchors have different dates and investment elections, so their difference cannot be attributed to business growth alone. M11-08 remains open.

## What reproduced

I checked the five commits since 9d45e4d, including both latest checkpoints. The public source and planner suites passed 377 and 17 cases respectively. All 30 preceding independent cases passed. The new direct distribution checks pass for both anchors. A third new case exposes the event validation gap below. Private evidence, market permission, original report, installed package and Windows browser runs remain implementation-reported.

| Experiment, USD per share | Downside | Base | Upside |
|---|---:|---:|---:|
| 2025-12-19, 80-day estimate from September, retain investment effects | 82.77 | 175.94 | 221.96 |
| 2026-09-30, retrospective only, remove net investment effect | 104.57 | 210.19 | 249.10 |

These controls use public statement figures, the five-year experimental thesis and a 10% equity rate. The independent calculation derives earnings via a geometric progression, discounts dividends and adds a stationary terminal distribution. It does not call the residual kernel to derive expected values. Equivalence establishes consistency under the same economics. It cannot establish the appropriate hurdle, incremental return, duration or payout policy.

For the 2025 base, opening book contributes $51.68, the first five years of discounted residual earnings $40.88 and the continuing premium $83.37, rounded individually. The premium contributes 47.39% of value. With the same first five years and expiry, the result is $92.56. Changing the equity rate to 8% or 12% gives $232.61 or $138.88 respectively under the current continuation rule. It resets terminal income when the rate changes. Describe the five explicit years as fixed in this comparison.

The 18.82% base return on incremental reinvestment is a midpoint assumption. It generates roughly 14.06% annual growth between explicit years. Neither observed book returns nor one quarter of adjusted growth justifies a permanent advantage. Show expiry, a finite fade and persistence separately. Keep the 20% example separate from a personal policy. Use the unrounded downside for the entry limit and floor a maximum tradable cent. Label price premium and potential return with their denominators. No price or personal threshold is a production input to these tests.

Sources for the calculations include [FY2025 equity and repurchases](https://www.sec.gov/Archives/edgar/data/789019/000095017025100235/msft-20250630.htm), [September 2025](https://www.sec.gov/Archives/edgar/data/789019/000119312525256321/msft-20250930.htm), [FY2026 equity and repurchases](https://www.sec.gov/Archives/edgar/data/789019/000119312526323660/msft-20260630.htm) and [September 2026](https://www.sec.gov/Archives/edgar/data/789019/000119312526436133/msft-20260930.htm). See the [prior reconciliation](../95a5563/README.md) for the underlying flows.

## The 2025 stock plan

The [December 8 filing](https://www.sec.gov/Archives/edgar/data/789019/000119312525311196/d34077d8k.htm) reports approval on December 5 of a replacement stock plan. [Proposal 4 and Appendix A](https://www.sec.gov/Archives/edgar/data/789019/000119312525245150/d908201ddef14a.htm) identify a March 1, 2026 effective date, 226 million new shares of grant capacity and rules for carryovers and returned awards. This information was available before December 19. Capacity is neither an immediate share issuance nor a forecast of awards.

At the reviewed revision `valuation/forecast_bridge.py::interim` accepts items 5.02 and 5.07 based on codes and nonempty narratives. Even an unresolved award assessment passes when the snapshot digest matches. The digest binds an assertion without establishing its meaning. Conversely, every 424B2, FWP and item 8.01 is refused with no positive path for verified terms.

Require a dated source and a reasoned disposition for material events. Identify the affected class, terms, timing, effect on forecasts and residual uncertainty. Link any proxy or exhibit to the originating event. Verify every referenced digest, accession and cutoff. A rationale alone cannot clear missing evidence. Distinguish grants, vesting, withholding, net issues and retirement. Both annual repurchase tables exclude employee tax withholding, which the equity retirement debit captures more broadly. The debit per program share is a blended cost proxy. Test a separate withholding and replacement treatment without expensing awards twice. Keep the 2025 experimental calculation replayable even if stricter evidence requirements withhold a new screen.

## The 2026 events

| Evidence | Consequence |
|---|---|
| [October 28 8-K](https://www.sec.gov/Archives/edgar/data/789019/000119312526436149/msft-20261028.htm) | Segment recast. Separate from the financing. Check affected inputs and preserve prior vintages. |
| [Preliminary 424B2](https://www.sec.gov/Archives/edgar/data/789019/000119312526437008/d150456d424b2.htm) | Incomplete terms. Never substitute for final pricing. |
| [Pricing supplement](https://www.sec.gov/Archives/edgar/data/789019/000119312526439794/d799291dfwp.htm) | Check rates, amounts and scheduled settlement. |
| [Final 424B2](https://www.sec.gov/Archives/edgar/data/789019/000119312526442618/d150456d424b2.htm) | Accession ending 442618 contains the final prospectus and a separate fee exhibit. Both prospectuses have the same filename. Identify by accession and digest. |
| [November issuance 8-K](https://www.sec.gov/Archives/edgar/data/789019/000119312526447173/d178557d8k.htm) and [supplemental indenture](https://www.sec.gov/Archives/edgar/data/789019/000119312526447173/d178557dex41.htm) | Verify issued securities, seniority, settlement, claim rights and accrual from November 4. Reconcile one financing across the documents. |

The final supplement reports ten senior unsecured series totaling $25 billion. Eight fixed series total $23 billion and imply annual coupons of $1,284.25 million. Two floating series of $1 billion each use compounded SOFR plus 35 and 53 basis points. Apply the disclosed observation conventions and actual/360 for floating interest, 30/360 for fixed interest. Do not accrue these for the entire 79 days from September. Use an explicit cutoff for accrued days.

The front table sums to $24,911.915 million after underwriting discounts before other expenses. Estimated other expenses of $34.7 million imply approximately $24,877.215 million. The S-13/S-14 capitalization table bridges debt from $35,481 million to $60,358 million, with equity unchanged at $470,509 million in both columns. These are pro forma September balances before applying proceeds. Never treat them as observed December balances. Verify the specific series terms before concluding no conversion rights. Do not infer share issuance, repurchases or a particular use from general corporate purposes.

Model incremental interest, issue cost amortization, tax, proceeds income or deployment and any refinancing effects consistently, including forward periods. Keep scenarios separate from facts. Never deduct the principal again from a common-equity model or give permanent credit for unallocated proceeds. Show a sensitivity for unknown rates and deployment, withhold unsupported conclusions and preserve the September result. A real NO-GO in a demonstration remains acceptable.

## Handoff

Source links are for independent verification only. This report grants no access, does not supply a runtime feed and contains no private quote or contact. Follow the [current queue](../../../BACKLOG.md) and [acceptance criteria](../../../ACCEPTANCE.md#m11-10-intervening-events). Preserve prior archives, separate replay identities and both review gates.
