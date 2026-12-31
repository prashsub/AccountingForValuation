# Investment attractiveness and repricing

Start with the same company's required growth on two dates. Keep the old earnings and book per share fixed. A rise in the requirement means a more demanding growth assumption on that basis. A decline can still leave the price demanding. A low or negative implied growth rate can also reflect a fragile earnings base. Treat the research list as a prompt to inspect durability, never as an estimate of future performance or a trading instruction.

## Read the private reports

| File | Question |
|---|---|
| shortlist.csv | Which issuers pass at 10% on the last common closing date? Ordered by historical cushion, largest first. |
| earlier.csv | Which others pass on their own last available date? These observations may be much older. Never rank them alongside the common date. |
| repricing.csv | What happened to every member of the original population, including holds? Read status, session, screen, hold and challenges. |
| hurdles.csv | How do the answers change at 8%, 10% and 12%? One row per tested issuer and hurdle, including inverse holds. |
| manifest.json and coverage.json | Which assessment, archives, historical run and dates were used? Did permissions pass and how many cases reached each stage? |

Match by CIK to the [growth study](INDEX-SUSTAINABILITY.md) for the annual statements. Prices, earnings and book are USD per share. All rates are decimals except the hurdle labels 8, 10 and 12. Multiply a rate difference by 100 for percentage points. Empty fields are unavailable or inapplicable. Inspect the dated filing and price evidence before relying on any row.

## What changed

The [decision](ADR-028.md) limits this to a private fixed-claim sensitivity. The original cohort has five usable annual reports, three original growth points and no median EPS substitution. Rebuild the [assessment](INDEX-ASSESSMENT.md) and require all three original growth rates and both stress endpoints to reproduce within 1e-12. Retain the joint denominator stress on income per closing unit and trailing income.

Use the original symbol, unique security identifier, description and verified settlement file and line. Confirm the first price. Select the latest later usable close through the last matched session in the approved month, before looking at growth. Keep the closing date distinct from settlement. The [SEC](https://www.sec.gov/data-research/sec-markets-data/fails-deliver-data) supplies sparse prior closes and cautions that other providers can differ. Missing quotes do not imply an unchanged price. Neither dividends nor total returns enter this test.

Withhold a flagged intervening 10-K, 10-Q or amendment, a possible split or stock dividend, or a share-scale alarm. Check filings in Company Facts from the original session through the observation date inclusive. A date without an exact time can affect either close. These are limited signals. The archive cannot rule out all corporate actions, intervening news or other disclosures. Earlier observations expire on their own date for this comparison. Never substitute the last observation for the common date or fall back after a hold.

Holding earnings E and book B fixed, a price P implies perpetual residual earnings growth g = r − (E − rB)/(P − B) where the original inverse permits it. Compare prior_growth and implied_growth, then read growth_change. The premium fraction is the portion of price above the flat earnings capitalization E/r, divided by price. It can be negative. The price exercise isolates a mathematical effect. It cannot identify what caused the market to move.

## Research rule

Use the same per-share residual proxy and annual opening capital charges as the historical study at each hurdle. The cushion is the weakest of the three annual residual growth changes less the high end of the new sensitivity interval. A 0.03 cushion means the weakest historical growth rate exceeded that limit by three percentage points. This is a historical spread. It provides neither a margin of safety in dollars nor a statistical confidence bound.

The common shortlist requires all of the following at 10%.

1. The full market stress interval is positive and all three annual changes exceed the upper limit. A compound rate alone cannot qualify.
2. Cumulative operating cash flow covers cumulative income. Financials have no comparable industrial cash test. The dividend scope must be consistent.
3. The observed incremental parent return is at least the hurdle. Check leverage, acquisitions and distributions before interpreting the change in earnings per added dollar of opening equity.
4. The share of income left after cash dividends and gross repurchases meets implied growth divided by median opening ROE. This illustration assumes constant profitability, clean surplus, fixed shares and no outside funding. It uses the central growth estimate. It does not ensure investment opportunities or cash after capital expenditure.

Each screen column gives the first failed condition. The 8% and 12% screens rerun the economic test separately. Fewer shares can boost growth per share, and gains from acquisitions can inflate a short window. Check cash after capex and distributions and the weakest fiscal year. Missing inputs do not establish weak business performance.

## Private replay

Use the original approved [packet and inputs](INDEX-ASSESSMENT.md#local-replay) and a fresh private output directory. This opt-in experiment uses the approved November settlement files only.

```text
python -m valuation.index_repricing --assessment ASSESSMENT_RUN --run ANNUAL_RUN --facts FACTS_ZIP --snapshot SESSION_SNAPSHOT --packet PRIVATE_INPUTS.json --target 2026-11-27 --out PRIVATE_REPRICING
```

Open the printed run ID under PRIVATE_REPRICING/runs. Check authorization in coverage.json before reading any derived data. A missing permission suppresses the entire cohort on rerun. An invalid receipt fails the run. Existing copies and pointers can survive errors. Never rely on a previous export after withdrawal. Keep the packet, prices and all individual results private.

## November 2026 historical results

Of the 193 original companies, 186 had a later observation. Nine had intervening periodic filings, including eight on the common-date path. Seven had no later price. That leaves 107 repriced on November 27 and 70 earlier observations. At 10%, required growth fell for 64 of the 107 and rose for 43. None changed historical growth category. The result is conditional on the earlier population and available prices.

| Common session hurdle | Repeated | Uneven | Shortfall | Unavailable | Passed all tests |
|---|---:|---:|---:|---:|---:|
| 8% | 12 | 20 | 15 | 60 | 4 |
| 10% | 7 | 17 | 17 | 66 | 3 |
| 12% | 6 | 13 | 20 | 68 | 2 |

The final column is a subset of repeated cases. At 10%, two repeated cases had insufficient retention under the illustration, one lacked a retention estimate and one lacked an incremental return estimate. Two of the three shortlisted names also qualified at both other hurdles. Among 70 earlier observations, five repeated at 10% and two passed all tests. Keep those separate. A small number of annual changes, post-session roster selection and missing evidence limit generalization.
