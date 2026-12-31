# Growth sustainability analysis

[Decision](ADR-027.md) · [Unified assessment](INDEX-ASSESSMENT.md) · [Growth calculation](INDEX-IMPLIED.md)

## How to read a company

Start with `sustainability.csv`. The 10% columns put the market's implied annual growth in residual earnings next to a historical per-share proxy. A high past rate after a depressed starting year can be fragile. Check the latest change, how many annual changes beat the requirement, financing, payouts and conversion of earnings to cash. Read both the supporting observations and the challenges. These observations are independent, with no combined score or investment recommendation.

Use `hurdles.csv` for each required return and `annual.csv` for the underlying fiscal years. Match by CIK. Rates and ratios are decimals. Currency amounts are USD, share counts are units and price data is per share. The first year supplies opening capital for the next period. Blank means unavailable or inapplicable. See the manifest for the inputs and extra SEC tags, then the original assessment's evidence file for the matched accessions and tags. Keep all results private.

## A test of historical consistency

Freeze the previous roster and use only the filings available before the price session. Keep every company with a usable five-year history and a growth point at all three hurdles, excluding the separate median EPS cases and paused REITs. Membership depends on the price comparison, so it is suppressed when permissions are missing. This selected group cannot establish results for the whole index.

At each hurdle r, use the exact previous price P, common book proxy B and selected earnings E. Confirm that B + (E − rB) / (r − g) reproduces P to a cent. The implied g is the perpetual growth of residual earnings required by that equation. It differs from revenue growth, share appreciation and investor return. The three-year requirement (1 + g)³ − 1 is the cumulative equivalent of that hurdle. It is an illustration, with no future earnings supplied.

Historical parent residual earnings equal net income less r times opening parent equity. For the historical per-share comparison, subtract the same opening capital charge divided by the year's weighted average basic shares from reported basic EPS. This is an indicative common proxy. It uses the original annual per-share presentation. Opening parent equity is not a verified roll-forward of common capital. The market equation starts with closing book. This test compares growth rates, and does not splice the two residual levels into a continuous series.

Five annual records support four historical residuals and three year-to-year changes. For positive comparable observations, use the cube root of the last divided by the first, less one. Keep the previous solver's stress limits. They describe input sensitivity, not statistical confidence. Recompute the historical residuals and comparisons at each return.

| Finding | Rule | What to check next |
|---|---|---|
| repeated | Each of the three changes exceeded the upper stress limit | Check whether margins and investment returns persist without extra leverage or acquisitions. |
| uneven | The compound rate exceeded the upper limit but at least one change did not | Inspect the weak year, recent direction, buybacks and any rebound from a low base. |
| shortfall | The compound rate was below the lower limit | Identify the margin, capital return or share-count change that would have to improve. |
| overlap | The compound rate was within the stress limits | Resolve sensitivity to the starting year, reported amounts and hurdle. |
| unavailable | The economic basis or history did not support this comparison | Read the hold and the annual data. No negative inference follows from a missing comparison. |

Hold a mismatched interim or filing basis, multiple classes, cover shares, senior exposure, nonpositive equity, unresolved parent-to-common links, different earnings inputs, split-affected residual years and missing or inconsistent share counts. Apply the annual screen's broad factor-of-two check to average versus closing counts and adjacent average counts. Never repair an apparent unit mismatch by scaling it. A nonpositive residual anywhere in the comparison window prevents the compound rate. The first applicable hold is reported. Annual observations from other bases remain diagnostics and should not be chained across a flagged split or claim change.

## Capital and cash checks

- Return on equity uses net income over positive opening parent equity. Inspect the median of the four annual returns, the latest return, the count above the hurdle and the movement in assets divided by equity. Small book balances can magnify return on equity. Operating margin is operating income over revenue. Asset turnover is revenue over ending assets.
- Incremental parent return compares the change in net income between the first and fourth charged years with the change in their opening equity, only for a positive increase in capital and positive opening balances. It is sensitive to acquisitions, distributions and write-downs. It does not isolate the return on a single investment. Compare aggregate growth with per-share growth and the change in weighted average shares.
- Under constant positive excess ROE, fixed shares, clean surplus and no outside financing, retained income grows book and residual earnings at retention × ROE. Divide a positive g by median historical ROE only when that ROE exceeds the hurdle and the comparison is usable. A fraction above one implies that retaining all earnings would be insufficient under the illustration. Negative requirements are left blank.
- Compare that illustrative fraction with one minus the five-year sum of cash dividends and gross common repurchases divided by cumulative positive net income. Use common dividends if available, otherwise the reported total with its scope marked. Cash payouts can exceed earnings. This is a funding diagnostic. Timing, share issuance and other equity movements prevent treating it as a clean-surplus retention measure. Issuance and stock compensation are shown separately. Missing observations leave the affected total blank.
- Cash conversion is cumulative operating cash flow divided by positive cumulative net income over the same five years. Inspect the annual cash-to-income differences and cash remaining after reported purchases of property, plant and equipment, then dividends and repurchases. These figures exclude acquisition costs and many other cash needs. A cash conversion ratio below one invites inquiry into working capital and accruals. A large ratio can reflect noncash charges. Neither ratio proves earnings quality. Financials retain filing facts without an industrial cash conclusion.
- Additional cash and acquisition observations require the exact accession, original 10-K, filing date, full fiscal period and consistent nonnegative USD amount. A positive business purchase or acquired goodwill flags a possible acquisition contribution. Absence of a flag does not establish organic growth. Inspect share issuance, financing, one-time charges and structural changes before relying on a past trend.

## Reproduce privately

Use the same [unified inputs](INDEX-ASSESSMENT.md#local-replay) and dated permissions. Supply the content-addressed assessment, the original annual run, the pre-session statement snapshot and the local packet.

```text
python -m valuation.index_sustainability --assessment ASSESSMENT_RUN --run ANNUAL_RUN --facts FACTS_ZIP --snapshot SESSION_SNAPSHOT --packet PRIVATE_INPUTS.json --out PRIVATE_STUDY
```

The reader replays current permissions, verifies the assessment receipt, rebuilds the projection and checks the filings against the pinned ZIP. The later statement ledger, if present, is checked only for file integrity. Removing a permission input yields an unauthorized summary without issuer rows. A failed integrity check stops the run. Previous exports remain private. Do not use earlier data after withdrawal. Open the printed run ID under `PRIVATE_STUDY/runs` and verify `coverage.json` before reading results. No new download, scheduling, interface, forecast or deployment is involved.

## November 12, 2026 study

The December 27 roster has 500 issuers. The earlier session is a fixed-cohort historical comparison. It does not establish index membership or contemporaneous archive availability. All five annual filing dates precede the session. The underlying closes are indicative SEC settlement observations. No company-level data is published.

| Hurdle | Repeated | Uneven | Shortfall | Overlap | Unavailable | Selected |
|---|---:|---:|---:|---:|---:|---:|
| 8% | 19 | 37 | 42 | 0 | 95 | 193 |
| 10% | 13 | 29 | 48 | 0 | 103 | 193 |
| 12% | 9 | 22 | 52 | 0 | 110 | 193 |

At 10%, 42 of 90 comparable issuers cleared the compound requirement, including two with a negative implied rate. Clearing a low bar does not establish positive growth. Only 13 cleared the upper limit in all three changes, including a case where price implied a decline. Nine cleared every change at every hurdle. A higher hurdle changes both the price-implied rate and the historical capital charge. Do not infer that the ratios describe a random sample or that past demand will be sustained.

The first barriers at 10% were nonpositive historical per-share residuals (32), senior exposure (22), period or filing mismatch (17), unbridged splits (12), class or cover proxies (11), nonpositive equity (7) and share-scale conflicts (2). No per-share growth rate is estimated across these barriers. In two shortfall cases, five reported EPS observations differed by about 0.57–0.86% from parent income per average share without an explicit common-income tag. Retain the reported per-share proxy and check allocations before drawing conclusions. A recovery from a loss can be economically meaningful despite an undefined compound growth rate.

Operating cash covered cumulative earnings in 138 of 150 available cases. The screen excluded 32 financial issuers from the industrial cash test and left 11 other cash comparisons unavailable. Payout data supported 110 gross retention ratios. Three issuers switched between common and total dividend disclosures, including one with a retention comparison. Inspect the annual scope before interpreting these ratios. The 10% retention illustration could be compared with observed retention after repurchases in 55 cases. Sixteen met the illustration. Among the 13 repeated cases, five met it, four fell short and four lacked an applicable comparison. Measure funding separately from historical growth. Gross repurchases, changing leverage, outside capital, investment timing and elevated or declining profitability can decouple them.

Use a later filing to check whether recurring income net of the opening equity charge still grows, whether operations generate the cash to fund investment and distributions, and how much changed through acquisitions or share counts. The [November repricing experiment](INDEX-REPRICING.md) isolates the effect of the change in price on a frozen accounting basis.
