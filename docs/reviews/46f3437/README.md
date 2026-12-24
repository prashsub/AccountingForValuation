# R1 and R2 independent review

Reviewed `ec3dd0e..46f34376aebe98d995c662e9070537ee9b724c75` on 2026-12-24. [Implementation notes](../../TICKER.md) · [Public controls](acceptance_cases.py)

**Disposition.** Keep the two Microsoft scenarios as indicative annual research. I reproduced the arithmetic. I would not adopt the base case as a default forecast or enable an investment decision. The most useful next test is how the estimate responds to information available between fiscal close and the assessment date. Leave the completed work intact. R3 remains unstarted, M16 paused and M11-08 open.

## The first forecast year deserves attention

In `valuation/business.py` the first forecast starts with the previous year's revenue. New funds first earn a return in year two. In `valuation/screen_context.py` the interim filing informs the dividend bridge. The bridge explicitly carries the June thesis to December without updating operating results. Even the optimistic scenario assumes zero full-year revenue growth in year one. This is a documented convention with a consequential implication.

| Information available at the cutoff | Dec 19, 2025 | Dec 18, 2026 |
|---|---:|---:|
| September quarter revenue growth, year over year | +18.43% | +18.80% |
| September quarter operating income growth | +24.25% | +20.95% |
| Remaining nine months revenue growth needed for the flat first year | −5.59% | −5.75% |
| Remaining nine months operating income growth needed for the base margin | −11.67% | −9.58% |
| Annual model carried to December, USD/share | 143.55 | 181.02 |
| Known-quarter level and margin stress, USD/share | 159.04 | 196.49 |

For each growth check subtract the reported quarter from the modeled full year and compare with the prior year's corresponding nine months. A contraction is possible. An explicit business reason would make that case easier to evaluate.

The stress replaces the prior September quarter in annual revenue and operating income with the newly reported quarter, keeping the other nine months flat. Recompute the margin and use it for the entire projection, preserving the remaining inputs including June book, initial settlement dollars and capital per additional sale. This changes both the starting point and future profitability. It assumes spare capacity for the step in sales. It is a diagnostic only. An updated valuation needs the actual investment, book and payout bridge. Avoid adding a quarter twice or collecting its distributions twice.

**Hindsight check only.** The first base forecast implied FY26 revenue of USD 281.724 billion and operating income of 124.504 billion. FY26 subsequently delivered 331.839 and 155.237 billion respectively. The forecast missed by 50.115 and 30.733 billion. Even the flat remaining-period diagnostic implied only 293.812 and 135.937 billion. This is a retrospective observation from one business. No FY26 annual outcome belongs in the December 2025 forecast.

## What the long-term assumption buys

At a fixed 10% required return and otherwise unchanged base inputs, the values below include the same date adjustment. Each row changes a single policy relative to the base. The five-year investment period is distinct from the time allowed for excess profitability to fade.

| Dated conditional value in USD/share | 2025 | 2026 |
|---|---:|---:|
| Fade all excess earnings over five years after year five | 98.56 | 127.36 |
| Keep initial excess dollars forever and fade new excess over five years (base) | 143.55 | 181.02 |
| Keep all excess earnings on year-five closing capital forever | 164.98 | 218.75 |
| Double the fade period on new capital only | 147.61 | 188.17 |
| Extend funded investment to year ten, then apply the original five-year base fade | 161.96 | 215.04 |
| Extend funded investment to year fifteen, then apply the same fade | 187.49 | 265.59 |

The existing franchise assumption adds 44.99 and 53.65 per share versus fading everything, measured before rounding. Base protects the initial **dollar** excess over the capital charge. It does not assume constant company-wide ROE. Year-five reinvestment becomes productive in year six. From then on all income is distributed and book stops growing. Preserving returns and continuing to deploy new capital are different forecasts. The final two rows use the independent formula with unchanged marginal returns and retention for longer. Evidence of demand, capacity and competition would be needed to support them.

**Other exposures.** Raising replacement cost by 25% alone reduces base by 5.70 and 6.27 dollars. Raising capital required per added sales dollar by 25% reduces it by 4.94 and 7.50. Lowering margin by two percentage points costs 8.07 and 10.02. Higher gross debt or depreciation in isolation changes memorandum schedules but cannot change the price while carry, margin and capital intensity stay fixed. A refinancing or utilization stress must transmit to earnings or funding. Avoid deducting debt or expensing depreciation twice. The reported common presentation remains a provisional proxy. The tests do not establish complete legal continuity or award economics.

## Suggested next product increment

1. Keep `business-1` reproducible. Add a dated view with the last annual anchor, actual interim results, remaining forecast and implied year-over-year changes side by side. Show the annual view with its cutoff warning if interim evidence is inadequate. Use the existing two quarters before expanding collection.
2. Explain the remaining demand and capacity assumptions, bridge owner earnings to opening and closing book and net payouts, and vary the investment period separately from margin and fade. Freeze before comparing with price. Compare forecast and realized operations only when the later filing becomes eligible. Preserve earlier bytes.
3. Lead with price premium over base (`price / value - 1`) and show the separate move to base (`value / price - 1`). The existing signed discount uses value in the denominator. A negative discount greater than 100% in magnitude can easily be misread as a prospective loss. Neither percentage predicts a return.
4. Once authorized, try the same workflow on a contrasting company before promoting any Microsoft-specific interpretation to a reusable rule. Keep the unresolved historical search tests separate from the indicative experiment.

## Verification and limits

- Source and isolated wheel each passed 422 application tests. The 16 boundary cases are a subset. Planner passed 25. Both existing independent runs passed 50 and failed the same [three historical searches](../a3d1fcf/README.md). No change to those cases.
- Run `python -m pytest -q docs/reviews/46f3437/acceptance_cases.py`. Twelve additional cases passed on both installations. The independent calculation sums geometric owner distributions plus terminal book, a level residual stream and a finite declining stream. It compares all 108 combinations against the residual and cash paths and reproduces all six rounded dated values. The last two rows of the duration table use `independent(x, p, horizon)` with 10 or 15. Apply `bridge` after the fiscal calculation.
- Separately, all six market inverses agreed with a direct solution. At year five let T equal the accumulated fiscal-equivalent price after removing discounted payouts, less ending book per share. With year-five residual per share R, solve `g = (r*T - R)/(T + R)`. The implementation repriced each supplied close within a cent. This replaces the entire tail. It is a conditional requirement on residual earnings, distinct from sales growth. Quotes and inferred rates remain outside the repo.
- I used the handoff for closes. I did not independently authenticate those quotes, reopen private receipts or Windows reports, repeat the private browser run, or certify ownership. This is a public-input model review. It does not establish an independently verified trading signal.

Public cross-checks include Microsoft [FY21](https://www.microsoft.com/investor/reports/ar21/index.html), [FY23](https://www.microsoft.com/investor/reports/ar23/index.html), [FY25](https://www.sec.gov/Archives/edgar/data/789019/000095017025100235/msft-20250630.htm), [September 2025](https://www.sec.gov/Archives/edgar/data/789019/000119312525256321/msft-20250930.htm), [FY26](https://www.sec.gov/Archives/edgar/data/789019/000119312526323660/msft-20260630.htm) and [September 2026](https://www.sec.gov/Archives/edgar/data/789019/000119312526436133/msft-20260930.htm). Controls use USD millions and millions of shares. No redistribution of source packages.
