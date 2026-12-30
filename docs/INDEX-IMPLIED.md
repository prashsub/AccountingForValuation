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
