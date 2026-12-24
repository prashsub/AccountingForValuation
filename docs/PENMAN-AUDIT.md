# Accounting for Value · implementation audit

**Scope.** [Published baseline](https://github.com/prashsub/AccountingForValuation/commit/2b7501afe200392b28499cdaaa0debe8da46ca04) · Windows, installed 0.1.1.dev1, Python 3.12.16, DuckDB 2.0.1, tzdata 2026.6. Audit changes are documentation only. Source checked directly in the signed-in Windows CUP Reader, Stephen H. Penman, *Accounting for Value*, Columbia University Press, 2011, electronic ISBN 978-0-231-52185-7. Locators use chapter and topic because text reflows. All analysis below is our own. A disposition applies to the particular check, never an endorsement of an assumption.

Three evidence levels matter.

- **Panel** · Installed offline annual watch, [two cutoffs and coverage](BENCHMARK.md#coverage-by-stage), retrospective evidence, no invented inputs. Two independently corroborated closes, no priced rows out of twenty. The separate [Reading trial](PROVIDER-TRIAL.md#m9b-numeric-inventory) tests amended evidence and rejection of an unresolved multi-class claim, outside that denominator.
- **Case** · [Costco filings and reproduction instructions](CASE.md), reviewed single class, fiscal 2026 and next interim, raw USD closes Oct 8 and Dec 17. Same private tax and hurdle across dates, unresolved allocation, no point estimate. Reran first, next and both replays on this wheel. Private inputs and outputs stay local. This narrower path cannot validate automatic annual normalization.
- **Regression** · Existing offline tests verify arithmetic and refusal paths only. No eligible real two-year equity forecasts or live priced panel row. No new example companies.

## Metric dictionary

Version **1** for each ID below, local to this audit. Chapter numbers map to the checks below. Links at each group identify the defining code. The named checks there and in the corresponding chapter are the verification for each row. Unless qualified, use one consolidated issuer, one eligible common claim, one vintage and currency. Case totals in USD millions, counts in millions, watch facts in base units converted to millions by normalize, prices and per-share results in USD per common share. The equity kernel accepts any consistent single basis and cannot detect a mixed one. Stocks are snapshots, flows sum only across disjoint periods on a comparable basis. Use signed additions unless subtracted explicitly. Recompute ratios from matched totals, never sum rates, per-share numbers, alternative scenarios or overlapping periods. Rates are annual decimals. Missing required evidence blocks the dependent stage, with no inferred zero. Pure functions generally raise on invalid numbers, higher layers can withhold.

### Common equity and price

[claims.reconcile_claim](../valuation/claims.py), [case.verify](../valuation/case.py), [research.check_statement](../valuation/research.py), [model](../valuation/model.py) and [returns.implied_return](../valuation/returns.py). Checks in [claims](../tests/test_claims.py), [case](../tests/test_case.py), [model](../tests/test_model.py) and [inverse return](../tests/test_extra.py).

ID · display | Origin and definition | Scope, use and limits
---|---|---
B · common book | Calculated from reported assets − liabilities − minority − preferred, tie parent book before preferred | Ch 2, period end becomes next opening. Claim or positive opening failure blocks. Claim.book_per_share uses B/S. Case requires independent common-only evidence.
E · common earnings | Reported period net attributable to same claim in case. Assumed annual earnings in project | Ch 2, positive profits add. Basic and diluted EPS use corresponding weighted counts for statement checks, never automatically feed forecasts. No generalized participating-security allocation.
D · net distribution | Assumed annual payout, positive outflow, negative net contribution. In project B′ = B + E − D | Ch 2, closing book roll. Case instead checks opening + net + signed movements including OCI, compensation, release taxes, buybacks and declared dividends. These movements are not all dividends. No separate direct-movement argument in project.
S · ending shares | Reported and checked opening × split + issues − repurchases, flows in closing units | Ch 2, claim and per_share require positive ending count. Weighted basic and diluted are period averages, positive and ordered. Case checks releases and retirements on its fixed basis.
RE · residual earnings | Calculated E − r × opening B, annual excess to common, can be negative | Ch 2, project.Year.residual discounted at t by (1+r)^t. Positive hurdle r assumed for equity. A return on average book would change this charge.
V · equity value | Calculated opening B + discounted RE + discounted continuation. At T continuation = RE_T × (1+g)/(r−g), or zero for expiry | Ch 2–3, project.value in input units. Annual residual growth g assumed, −1 < g < r. Explicit T counted once. Check distributions plus terminal book and premium. Expiry can end at zero book.
P · observed close | Reported historical market input, raw session price on matched claim and split basis | Ch 1,3. [Market import · resolve and join](../valuation/market_observations.py) and [checks](../tests/test_market_observations.py) separate from statement selection. No adjacent-session substitution. model.compare uses positive P and reference V on identical basis, margin 1−P/V, upside V/P−1, review V×(1−assumed cushion). No trading rule.
G · implied residual growth | Market-implied model.implied solves r − [RE_T/(1+r)^(T−1)]/(P−anchor), anchor = B + PV of RE before T | Ch 3, conditional annual growth, default interval [−50%,20%], spread above 0.000001, rejects expiry and weak identification. Never sales growth.
R · implied return | Market-implied two-year hurdle solving V(r,g)=P with fixed g, including r in each charge | Ch 3, implied_return retains one feasible quadratic root in [1%,40%] by default with spread above 0.000001. Rejects repeated, multiple or absent feasible roots. Neither inverse is the annual watch output.

## Chapter checks

### 1 · Business evidence and the price challenge — partial

Reader locator · opening investment principles and later discussion of uncertainty in prices. A quoted price cannot establish earning power. Inspect the business and separate defensible records from beliefs about the future. [annual_feed.sec_directory and normalize](../valuation/annual_feed.py) preserve missing dimensions. [assessment.evaluate](../valuation/assessment.py) and [watch_report.detail](../valuation/watch_report.py) separate evidence, assumptions, price and recovery. Both actual MSFT annual JSON views say withheld for claim, with no scenario range in HTML. An available P cannot repair missing ownership evidence. The Costco statements anchor B, E and S, but sustainability, tax, financing classification and risk remain judgments. Business durability and investor-specific safety margins require human review.

### 2 · Accrual timing and the residual anchor — supported arithmetic, partial scope

Reader locator · contrast of investment with cash generation, then the opening-capital return discussion around valuation principle 3 and the flat residual benchmark. Charge prior capital, carry retained earnings forward and distinguish reinvestment from expense. In the case, FY assets less liabilities = 89,045 − 53,242 = 35,803. Independently 29,164 + 9,226 + 150 + 929 − 361 − 847 − 2,458 = 35,803. Next quarter 35,803 + 2,514 − 351 + 492 − 351 − 274 − 13,967 = 23,866, also 95,167 − 71,301. Exact USD millions on both rolls. FY S = 443.237 + 0.920 − 0.891 = 443.266, distinct from weighted 443.953 basic and 444.427 diluted. All 10 then 11 statement checks passed within half the displayed unit. Omitting OCI or substituting weighted shares breaks these ties.

For V, test_bridge matches the distribution route to 1e−10 absolute and distinguishes expiry from persistence. test_investment confirms retaining funds at the hurdle adds no premium. This verifies clean-surplus algebra given aligned E and D. It cannot authorize simply projecting reported net with dividends when other movements exist. The case uses an operating model instead.

### 3 · Price decomposition and implied expectations — supported conditional inverses, partial application

Reader locator · price components around figure 3.1, growth benchmarks and chapter note 4. Hold the anchor and near-term forecasts fixed, then ask what the remaining price requires. For two years, model.chapter3 gives B + (RE₁ + RE₂/(r−g))/(1+r). Folding the last explicit year into the perpetuity recovers G without duplicating it. test_chapter3 recovers all three growth inputs within 1e−10. test_return recovers the fixed-growth hurdle to 1e−10 and rejects competing roots. Both inverse implementations reprice at relative 1e−10 or absolute 1e−9.

If both remaining price and residual vanish, growth is unidentified (test_investment). Opposite signs do not sustain this perpetuity. Negative residuals can reprice (test_bridge), but increasing their magnitude destroys value. The mathematics alone does not justify an optimistic growth interpretation. The case solves for a level of operating income instead and repriced both actual closes at both endpoints within USD 1e−8/share. These are different questions. No joint estimate of risk and growth.
