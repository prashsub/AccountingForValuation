# What residual earnings growth would explain this price?

Use this retrospective screen as a starting point for research. Keep three quantities separate.

- **Annual** uses the original year-end common book proxy. Reported earnings may include one-time effects.
- **Cover** uses annual parent equity with affirmative preferred evidence and a share count from the cover of the same 10-K. The observation must be unique, between fiscal close and filing, at most 90 days after year-end and within 5% of basic weighted shares. The weighted count is only a check. Use this proxy only if closing shares were absent. The share date stays visible.
- **Parent bound** and **cover bound** show only a range when preferred proof is missing. They use year-end and cover counts respectively. A known senior claim, conflicting evidence or nonpositive parent equity stops the calculation. Never substitute the ceiling for common book or pool the ranges with point estimates.

## Calculation and limits

Let P be the raw close, E reported annual basic EPS, B the historical book proxy and r the hurdle. Repeat annual EPS once to obtain residual earnings E − rB. The existing solver inverts P = B + (E − rB)/(r − g). The result g is the constant annual change in residual earnings required under this model. A negative residual growing in magnitude is a worsening deficit. This is neither expected stock return nor company revenue growth. No interim roll-forward, normalization, complete corporate-action or dividend bridge is assumed.

Stress price and EPS by half a cent either way. Stress B by 1% for annual shares and 5% for cover counts to flag sensitivity to the denominator. These are diagnostic scenarios. They do not guarantee reporting precision or cover undetected actions. Check all eight corners. Reject overlapping price and book intervals, uncertain residual signs, nonconvergence, growth outside the existing solver policy and failures to reprice to a cent. Each rate can fail independently.

For bounds, assume common book is positive and no larger than parent equity per share under the chosen share basis and stress. This requires any senior amounts within parent equity to be nonnegative. Evaluate the limit g → r − E/P as B approaches zero from above. Never record a zero balance. At the upper end use the stressed parent ceiling. With no pole inside the domain, g = (rP − E)/(P − B) is monotone in each input holding the others fixed, so the extreme corners enclose the full range. These intervals test a conditional allocation. They carry no probability estimate.

## Reproduce privately

Use the original [annual snapshot](INDEX-SCREEN.md), identical Company Facts ZIP and both [settlement exports](INDEX-SETTLEMENT.md) with the current review and grant. Recheck rights and get separate owner approval for the month and this derived use. After approval create consent.json with scope `indicative-residual-1`, origin `SEC fails-to-deliver`, month `2026-11` and grant_sha256 equal to the SHA-256 of the grant as serialized by valuation.index_sources.encoded. The pin checks consistency only.

```text
python -m valuation.index_implied --run RUN --facts companyfacts.zip --archives cnsfails202611a.zip cnsfails202611b.zip --review review-v2.json --grant grant-v2.json --consent consent.json --session 2026-11-12 --out private-growth
```

The program replays source archives offline into a temporary directory. A missing grant or consent produces a fresh unpriced report. A mismatched pin stops publication and leaves the prior pointer intact. Use a dedicated directory, check latest and retire any superseded exports. growth.csv groups point estimates by basis and sorts by 10% implied growth within each group. bounds.csv contains only ranges at 10%. Values are decimals, so 0.05 means 5% annually. companies.csv includes holds and next steps for every listing. A prior candidate identifies a possible earlier annual with existing flags retained. A new filing review and price match are required before use. history.csv contains all accepted settlement observations including failed inversions. coverage.json counts distinct issuers by hurdle and basis. Do not pool different sessions or add the reviewed December results.

## November 12, 2026 results

The retrospective run uses the December 27 roster and December 30 annual cutoff. Of 500 issuers (503 listings), 301 had a permitted historical comparison on the broadest November date. The 10% column starts with 99 annual book inputs, 34 cover proxies, 63 parent ceilings and 18 cover ceilings. A further 87 priced companies had no usable basis. No annual or reviewed result changed.

| Hurdle | Annual points | Cover points | Parent ranges | Cover ranges |
|---|---:|---:|---:|---:|
| 8% | 89 | 31 | 57 | 16 |
| 10% | 82 | 25 | 48 | 14 |
| 12% | 79 | 17 | 42 | 12 |

At 10%, 16 annual inputs had no convergent solution and one had an uncertain residual sign. Those 17 are valid refusals. Among the 107 points, 96 supported all three rates. Across 18 sessions the 10% reach was 84 annual and 26 cover points plus 50 parent and 14 cover ranges. An issuer may appear on multiple days. No mixed-date ranking was produced.

### Where coverage can improve

1. Retrieve the equity note or balance sheet from the original filing for 81 priced issuers with unconfirmed preferred claims. Start with the 48 parent ranges already supported by direct closing shares. For 18 of the 81, closing shares also need work. A prior year's zero or a missing tag is insufficient.
2. Resolve direct fiscal closing counts for 34 cover proxies and obtain missing counts for 25 other companies. Only 25 of the proxies currently have an indicative point at 10%. Recompute every result after changing a denominator.
3. Of 24 annual selections filed too late, 12 earlier filings in the local annual archive have a book candidate with existing flags retained. Rebuild the earlier-date snapshot and recheck events and identifiers before attaching any prices. These candidates may overlap with other work.
4. Separate the 77 financial and 27 real estate specialist cases. Financial companies need a common claim after preferred capital and an appropriate equity method. REITs need a property earnings and recurring investment analysis. Establish specialist evidence before attempting a common per-share comparison.
5. Keep negative earnings, nonpositive or missing equity, conflicting claims and inverse failures visible. More dates alone added only three point estimates in November. The opportunity counts overlap and are not forecasts of additional results.
