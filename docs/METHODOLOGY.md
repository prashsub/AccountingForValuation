# Accounting and valuation methodology

See the [chapter audit and metric dictionary](PENMAN-AUDIT.md) for the pinned implementation, real filing checks, differences between calculation paths and unresolved questions.

All examples below are synthetic. The implementation uses annual, nominal rates expressed as decimal fractions, end-of-period flows and a single consistent claim and currency scale. A required return is a user assumption. The program does not estimate an appropriate hurdle for a company.

## Sources and scope

- **Accounting identities** govern changes in common equity, net investment, financing and per-share units. Clean surplus is an additional forecast assumption. Reported statements can contain other equity movements.
- **Valuation framework.** Stephen H. Penman, *Accounting for Value*, Columbia University Press, 2011, chapters 2–3, motivates the book anchor, residual earnings and reverse question. Chapters 4–5 motivate separating operations from financing and testing sensitivity to accounting choices. Chapters 6–7 discuss growth and return. These are references for concepts. The calculations here use original examples. The repository contains no book extracts or exhibits.
- **Project choices** include the two-year CLI, algebraic solvers and numerical guards, policy grid, eligibility rules, timing conventions, normalization alternatives, finite fade and audit records. These are conditional research assumptions. Source inputs are described in [filing checks](FILINGS.md) and the [SEC data API description](https://www.sec.gov/search-filings/edgar-application-programming-interfaces).

## 1. Reconcile the common claim first

Let B be common equity. For positive dividend, issue and buyback magnitudes, the historical bridge is

```text
closing B = opening B + common income + OCI − dividends
            + issues − buybacks + other signed direct movements
```

For example, `80 + 20 − 1 − 3 + 1 − 6 + 2 = 93`. A nonzero discrepancy outside the supplied tolerance fails. The private statement check uses signed movements, verifies assets less liabilities, and matches comprehensive income less income to OCI. Do not mix the two sign conventions. The general annual path allows a balance gap of 1.5 reporting increments and an equity movement gap of four increments. Reviewed study balances and signed movements have tighter checks.

Use ending shares for book and a fixed-share forward scenario. Use weighted average shares for historical EPS checks. Annual common income plus current cumulative income less matching prior-year cumulative income produces a trailing flow. For example, `100 + 30 − 20 = 110`. Require compatible issuer, claim, units, duration and period boundaries. Never difference EPS or sum point-in-time balances. No automatic split or multiple-class reconciliation is implied. See `accounting.roll_forward`, `edgar.trailing`, `interim.trailing_common` and `research.verify`. Evidence tests live in `test_accounting.py`, `test_periods.py`, `test_extra.py` and `test_research.py`.

## 2. Value a forecast of common equity

For opening book B₀, earnings Eₜ, net distribution dₜ, positive hurdle r and explicit horizon T, assume a constant share basis and no unmodeled direct equity movements. Net distribution is cash paid to the claim net of contributions. The low-level engine permits signed earnings and payouts. The screen requires positive earnings and covered nonnegative payouts.

```text
Bₜ = Bₜ₋₁ + Eₜ − dₜ
REₜ = Eₜ − r Bₜ₋₁
CVₜ at horizon T = RE_T (1+g)/(r−g)     for a perpetuity
V₀ = B₀ + Σ[t=1..T] REₜ/(1+r)^t + CV_T/(1+r)^T
   = Σ[t=1..T] dₜ/(1+r)^t + (B_T+CV_T)/(1+r)^T
```

Continuation is the premium **after** the last explicit residual. Growth starts in T+1. With g = 0, residual earnings continue at their last level. Expiry sets CV_T to zero and records no growth parameter. End book still belongs to the claim. No explicit closing book may be negative. Zero is allowed only on the final expiry date. The model requires finite inputs and −1 < g < r for a perpetuity. Close proximity of growth to r can amplify small forecast errors. A positive growth solution alone does not prove the implied reinvestment is feasible.

| DEMO at 10% | Opening | Earnings | Payout | Closing | Charge | Residual | PV residual |
|---|---:|---:|---:|---:|---:|---:|---:|
| Year 1 | 100 | 15 | 5 | 110 | 10 | 5 | 4.545455 |
| Year 2 | 110 | 16 | 6 | 120 | 11 | 5 | 4.132231 |

Expiry gives 108.677686. A perpetuity at zero growth adds 50/1.1², yielding 150. Discounting distributions and terminal equity gives `5/1.1 + (6+120+50)/1.1² = 150`. At two years the equivalent expression is `B₀ + [RE₁ + RE₂/(r−g)]/(1+r)`. At g = 0 it simplifies to `(E₂/r + d₁)/(1+r)`. Opening book and first-year earnings cancel **only for this flat two-year value**. They still affect residuals, expiry and inverse growth.

`model.project` checks the two identities within relative 1e−10 or absolute 1e−9. `model.chapter3` provides the two-year form. See `test_model.py` and `test_review.py`. The distribution identity is a cross-check with shared economics, not an independent cash-flow forecast.

## 3. Infer growth or return from price

**Hold r and the explicit path fixed.** Combine the final explicit residual and its tail. Write A for opening book plus the discounted residuals before T, and C for RE_T/(1+r)^(T−1).

```text
P = A + C/(r−g)
g = r − C/(P−A)
```

For DEMO at 125, A is 104.545455 and C is 4.545455. The implied annual change in residual earnings is −12.222222%. If P−A and C both vanish, growth is unidentified. Exactly one zero gives no solution. Price equal to opening book is not itself a failure. Expiry has no inverse growth. The screen withholds a negative terminal residual. The pure forward model can still test signed scenarios.

`model.implied` rejects magnitudes within 1e−8 times max(P, B₀, |A|), nonpositive spreads and a spread at or below 1e−6 including a relative 1e−12 boundary check. Default growth lies between −50% and 20%. These guards apply to inverse growth. They do not cap all forward sensitivities.

**Hold growth fixed instead.** For two years, recalculate both charges at each candidate return. Multiplying out the value identity gives

```text
r² + (1 − g − d₁/P)r + [g(B₀ + E₁ − P) − E₂]/P = 0
```

`returns.implied_return` uses a cancellation-resistant quadratic calculation. It rejects a negative discriminant or discriminant below 1e−12 and requires exactly one real root in the default 1%–40% interval with r−g > 1e−6. At g = 0 the DEMO return is 11.866518%. Both inversions must reproduce price within the forward identity tolerances. The two percentages answer separate questions. See `test_extra.py` and `test_review.py`.

## 4. Separate operations and financing

These functions require independently classified opening balances and after-tax flows. Use positive obligations and costs. Let OA and OL be operating assets and liabilities, FA financial assets, OI after-tax operating income, NFE net financial expense, H the operating hurdle, X other claims and Iₓ their attributed income.

```text
NOA = OA − OL = common book + NFO + X
NFO = financial debt − FA
RNOA = OI/NOA = (OI/sales) × (sales/NOA)
ROE = (OI − NFE − Iₓ)/common book
    = RNOA + (NFO × RNOA − NFE)/common book + (X × RNOA − Iₓ)/common book
Residual OI = OI − H × opening NOA
Free cash flow = OI − net investment
Common value per share = (operating value − NFO − X)/ending shares
```

`accounting.operations` checks the capital bridge and positive operating capital, common equity, sales and hurdle. No borrowing rate is inferred at zero net obligations. `operating_value` applies the residual and distribution identities to operating capital with the operating hurdle and the same terminal choices. `accounting.bridge` requires positive share count. Supply explicit noncommon claims and justify their valuation. Book financing amounts may differ from settlement values.

Example from `test_accounting.py`. OA 210 less OL 60 gives NOA 150. Debt 60 less FA 10 gives NFO 50 against common book 100. OI 18, NFE 3 and sales 300 yield RNOA 12%, ROE 15% and residual OI 6 at 8%. Investing 5 then zero and earning 18 then 18.4 preserves residual OI of 6. Flat operating value is 225. The liquidation test separately changes starting carrying value while preserving terminal cash. These are synthetic examples. Real-company operating classifications and a reconciled capital-cost model remain open.

## 5. Forecast selection and adjustments

The synthetic path reads explicit inputs. The annual reference uses the median of three beginning-equity ROEs times latest book under the gates in [FILINGS.md](FILINGS.md). It has no automatic continuation or price verdict.

The historical study requires matched first-quarter evidence, a reviewed common claim, intervening event checks and 0–45 elapsed days. It starts with reported trailing income. A persistence case either substitutes management-adjusted annual plus current less prior comparative income or separately removes a net tax benefit, after-tax temporary refunds and a midpoint interest adjustment. For instance, reported 110 less a net benefit of 1 and pretax amounts of 6 and 4 at a 20% proxy tax gives 101. Management disclosures and an analyst's choice to extrapolate them have different roles.

Divide annual income by ending shares, repeat EPS twice, and pay four ordinary quarterly amounts at each modeled year-end. Estimate opening book per share as reported book per share plus normalized EPS × elapsed days/365 plus any already charged dividend right still attached to the share. An already detached special payout is not deducted again. The reported and adjusted comparisons hold this estimated anchor fixed. Assume no new repurchases, issuance, special distributions or direct equity changes. Lumpy accruals, tax proxies and intra-year timing can invalidate this approximation.

The separate finite sensitivity holds year-two residuals in years 3–5, then uses 80%, 60%, 40%, 20% and zero in years 6–10. Full payout from year 3 keeps capital fixed. The last explicit period expires. See `bridge.fade`, `test_bridge.py` and the independent Decimal arithmetic in `tools/audit_history.py`.

## 6. Interpret the assessment

The default grid combines 8%, 10% and 12% hurdles with −10%, zero and +10% proportional changes to earnings **and payouts**. Both expiry and flat continuation contribute to minima and maxima. Review starts at 80% of the minimum. The additional fade and perpetual growth cases are outside this range. Thresholds are illustrative policy.

Premium equals price less reference. Margin equals one less price divided by reference. Upside equals reference divided by price less one. At a fixed 155 quote, reducing second-year DEMO earnings by 2 with fixed payouts lowers flat value by 18.181818 and raises premium by the same amount. The synthetic bridge evaluates price, then earnings changes. Its interaction compares the combined change with standalone effects and is already included in ordered steps. Historical changes use a separate same-date decomposition with policy last. See [decision behavior](REVIEW.md), `test_decisions.py` and `test_scan.py`. Overall coverage remains limited to supported annual paths and eligible claims.

## Experimental consolidated claim (M1-03)

For a single reviewed USD common class, require equalities in reported units. Assets less liabilities must equal total equity. Total equity less minority interest must equal parent book. Subtract preferred carrying amount once from parent book. This test assumes those are the only competing equity claims. Unsupported signs, a missing current proof (even with a prior zero), an unknown scope or an unexplained balance difference withhold the calculation. No inference of zero from an absent tag. The narrow demonstration accepts no rounding residual.

In the synthetic check, 500 less 260 gives 240. Removing 20 of minority and 30 of preferred leaves 190. Opening shares of 50 times the documented 2-for-1 factor, plus 2 issued less 7 repurchased in post-split units, give 95. Book per ending share is 2. Basic 97 and diluted 101 are weighted period counts on the closing basis. They cannot replace 95. The caller must establish a consistent split basis, scope and class before mapping facts. This checks arithmetic and ordering of weighted counts, without estimating daily transaction timing. Company Facts alone cannot supply this proof.

## Opt-in interim normalization (M1-04)

Call `valuation.snapshot.snapshot` on reviewed observations with an explicit fiscal calendar, issuer classification and cutoff. The opening common amount equals previous parent book less previous preferred. Add common income, OCI, issuance proceeds and signed direct entries, then subtract dividend and repurchase amounts. Require the result to equal the closing common balance. The fixture gives 160 − 10 + 50 + 1 + 2 − 1 − 5 − 7 = 190. Share transactions and dollar transactions have separate inputs.

Use the latest eligible annual common income plus current cumulative income less comparable prior cumulative income from the same intervening filing version. First-quarter income is cumulative. For Q2 and Q3 subtract preceding YTD from current YTD to isolate the quarter. In `tests/test_snapshot.py` the original comparison gives 100 + 50 − 40 = 110, and Q2 alone gives 50 − 24 = 26. Amendment A2 revises the comparative to 45, giving 105. It is public by November 3 but locally observed on November 7. A saved reference list still selects the original 110.

These are strict demonstration windows. Calendar quarters allow small day-count differences across leap years. Weekly periods must span integral weeks, with up to one extra week in the cumulative period. No automatic annualization, inferred splits or day-count rescaling. An extra week can affect comparability even when the arithmetic passes. The caller must review calendar boundaries, restatement consistency across filings, operating classification, share basis and scope. This prototype does not lift the existing study restrictions.

## Two-date research example (M2-03)

Run this from the root after installation.

```powershell
python -c "import json; from valuation.comparison import assess_date, compare; d=json.load(open('examples/two_dates.json')); a,b=[assess_date(d,k) for k in d['dates']]; print(a.value,b.value,assess_date(d,b.date,undo=True).value,compare(a,b))"
```

[The fixture](../examples/two_dates.json) stipulates a single common class with unchanged rights, USD, raw closes and no intervening cash distribution. A is a preliminary filing, B supersedes it and B/A amends only income. These are invented disclosures. The per-share arithmetic assumes the selected share count represents the same claim on both dates. Disjoint claims or anchors cannot be attributed. No split, tax, issuance proceeds or operating effects are inferred from the change in shares.

At the December 31 anchor, divide aggregate book and income by ending shares. Year one repeats income. Year two adds an assumed dollar increment to aggregate income before division. Use net payouts of 5 and 6 per share and the flat residual tail. D1 removes 1 after tax from year-two EPS. D2 undoes it in a separate counterfactual. The source observation IDs are pinned in the second scenario. For elapsed days before the first payout only, compound the reference at the hurdle on ACT/365. This explicit research convention does not change the scanner's matching-date requirement.

On January 10, A gives earnings 150 on 10 shares. At 10%, (5 + 16 / 0.10) / 1.10 × 1.10^(10/365) gives 150.392198. On February 28, B gives 11 shares and B/A gives income 165. The new increment 11 and D1 yield EPS 15. At 11%, (5 + 15 / 0.11) / 1.11 × 1.11^(59/365) gives 129.521215.

Price less value increases by 50.870983. Replacing quote, evidence, shares, assumptions, judgment and elapsed time in that order contributes +30, −13.672018, +14.500625, +13.630854, +8.213458 and −1.801937. Full precision leaves zero unexplained here. The alternative isolated changes require a signed interaction of +0.469134. That interaction is already included in the ordered path. The fixed order describes counterfactuals, without establishing causality. Differences from stored endpoint values stay unexplained.

## Unlevered annual experiment (M4-02)

`cashflow.Operations` supplies the same opening operating capital, period-end operating profits, operating taxes, net investment, annual unlevered rate r and continuation growth g to two engines. Capital rolls by investment. NOPAT is operating profit less the stated operating tax. The example assumes no separate financing flows or debt tax shield in operating income. A dollar of operating investment increases capital by a dollar. All quantities share a currency, issuer and valuation date.

* Operating residual income equals NOPAT less r times beginning capital. Add the discounted residuals to opening capital and grow the last residual at g. At the horizon the continuation premium equals the final residual times (1 + g) divided by (r − g). This uses the existing residual engine.
* FCFF equals NOPAT less net investment. Independently assume next-period NOPAT equals closing capital times the supplied terminal operating return R. Reinvest g times closing capital. The cash terminal at the horizon equals closing capital times (R − g) divided by (r − g). Discount explicit cash and the terminal to the anchor. This return applies to all operating capital in the steady state. A missing R disables this calculation.

Require positive capital, a positive discount rate, g greater than −1 and a spread above the project's minimum. This is a constant-return operating scenario. Negative first-year free cash is possible. Neither terminal growth nor sustainable return is estimated automatically.

### Independent control

Start with 100. Profits of 20 and 21 less taxes of 5 and 4.2 give NOPAT of 15 and 16.8. Invest 20 and 2.4. At r = 10%, g = 2%, R = 14%, cash is −5 and 14.4, then 122.4 × 12% = 14.688. The cash terminal is 183.6. The reference is −5 / 1.1 + (14.4 + 183.6) / 1.1² = 1750 / 11. Separately the residuals are 5 and 4.8. The continuation premium is 61.2. Adding discounted residuals and premium to 100 produces the same enterprise value. The difference between the two terminal components equals the closing capital of 122.4. Run `python -m pytest -q tests/test_cashflow.py` for an exact rational control and an independent flat case.

## Enterprise to common and tail diagnostic (M4-03)

`reconciliation.reconcile` compares both methods on one unlevered path and one dated claim. Require matching issuer, anchor and currency. Supply debt, excess cash, preferred, minority, ending shares and a diluted share scenario explicitly. Use positive claim magnitudes and reviewed values at the valuation date. The experiment treats all adjustments as incremental to the operating assets. Exclude cash needed in operations and avoid double counting financing tax effects. Subtract debt, preferred and minority once, add excess cash once and divide by the applicable share count. The diluted calculation assumes no conversion proceeds or numerator relief. It is a sensitivity, with no instrument-specific option valuation.

With debt 30, excess cash 5, preferred 4 and minority 2, common equals 1750/11 − 31. With 10 ending and 12 diluted shares the two bases yield 12.809091 and 10.674242 per share respectively. Raising first-year operating tax by 1 reduces both values before division by 1/1.1.

The operating return consistent with residual continuation is r plus the next residual divided by closing capital. In this case it is 14%. Set only the FCFF terminal return to 15%. Discounting the additional 1% × 122.4 / (10% − 2%) for two years and dividing by 12 explains +1.053719 per diluted share. The signed difference is FCFF less residual value. The report retains the unallocated remainder and flags differences over 1e-9 per share. It never averages. See `test_tail_diagnostic` in `tests/test_reconciliation.py`.

## Periodic example (M5)

Run `valuation compare --offline --config examples/periodic.json --out private/comparison`. The original synthetic fixture stipulates all-equity USD issuers with constant share count, no debt, excess cash, minority, preferred or dilution and explicitly supplied opening capital. Each dated close and forecast anchor is synthetic. Treat the selected capital as unchanged since the filing period. No real issuer may be classified from these assumptions.

Year one repeats reported operating profit, tax and investment. Year two adds the specified increment to profit while holding tax and investment fixed. Distribute all free cash to common. Both methods use the same central 10% rate and zero perpetual growth. The separate terminal return can reveal a mismatch. The residual grid shocks earnings and distributions together. Only the residual grid drives the illustrative low-end review threshold, even when another method differs. Incomplete cases sort after comparable cases, then by issuer. A withheld current observation never inherits an old price classification. Endpoint changes across dates have no causal allocation here. See [two-date research](#two-date-research-example-m2-03) for a separate fixed-anchor attribution.

HOLD moves from 125 to 155 with an unchanged reference of 150. NEW increases operating profit by 10, AMEND reduces it by 5 and keeps an inconsistent terminal return visible. Five other cases illustrate stale data, unresolved claims, bank funding, absent quotes and provider outages. The two files are replaced individually. Match both comparison IDs after an interrupted write.

## Conditional common reinvestment

`common-reinvestment-1` is a private analyst experiment under [ADR 009](ADR-009.md). It requires a dated election and can be removed by omitting `--thesis`. It does not change the operating admission gate, earlier records, policy defaults or evidence permissions. See [the assisted trial](BENCHMARK.md#dated-forecast-trial).

**Measurement.** For one class, start from verified annual common allocation and trace interim capital, retained income and OCI to the reported total. Match the interim cover, earnings role and awards evidence. Retain investments, obligations, lease financing and embedded taxes in common equity. Add no separate asset revaluation. Elect trailing reported earnings or a complete same-vintage after-tax removal. Never infer persistence from the issuer label. The downside stresses one further loss equal to the larger after-tax loss in the matched quarterly columns. These are conditional economic hypotheses.

**Shares and timing.** Future issued units, cash proceeds, compensation credit and other direct capital changes scale with net income at annual statement ratios. Offset new issues at the annual equity retirement debit per retired share. This is a proxy for the economic cost of keeping shares stable, including withholding. Actual vesting, grants, authorization and replacement prices can differ. Net income already expenses share compensation. Economic earnings equal net income plus compensation credit, signed other capital and proceeds less replacement cost. No second diluted-share haircut or historical incremental count enters. Assume no systematic OCI drift after the observed opening. Future annual dividends use the annual declared fraction of net income.

For a supported partial period use actual days / 365 of the selected earnings rate. The original declaration already reduced book. Require a verified liability, ex-entitlement and payment calendar before the cutoff. Do not claim settlement. Keep subsequent dividends cum until entitlement. Model the decline to the later cover count separately at the same retirement unit cost and hold shares flat thereafter. Compound the stub hurdle as `(1+r)^(days/365) − 1` and discount the estimated decision equity and net stub distribution back to the post-declaration anchor to check the bridge. No price enters. The alternative reporting-anchor diagnostic uses September shares and no time shift, and can never produce a price-eligible model.

**Forward economics.** Forecast economic earnings growth from retained common capital. With retention b, the high incremental return is capped by both initial economic earnings / interim book and comparable issuer-adjusted quarterly growth / b. This limits extrapolation. The central path halves the spread over the equity hurdle. The low path earns the hurdle on new investment. Use that return on the stub retention to enter year one, then multiply each year's retention by the incremental return to obtain the next change in economic earnings. Recover net income using the same replacement economics. The terminal transition supersedes further explicit growth.

The Penman-style residual is economic earnings less the equity charge on opening common book. Discount the explicit residuals, add opening book and the discounted continuing premium. At expiry the premium is zero. For flat residual persistence it is final residual / hurdle. Terminal economic income equals the charge on closing book plus the surviving residual, fully distributed at stationary book. Independently discount explicit dividends and this terminal annuity. Reconcile to `model.project` and report expiry, persistence, terminal dependence and two alternative hurdles with fixed operating paths. Divide by the same modeled share count. The reported range keeps original labels and excludes crossed paths. The horizon, return cap, fade, duration of competition, annual cost proxy, payout and tax persistence all require independent review. They are project choices, not universal prescriptions.

## Reviewed common forecast

The opt-in `reviewed-common-2` model supersedes the [first experiment](#conditional-common-reinvestment) for new supported scenarios. Keep the matching old wheel for strict replay. Disabling `--thesis` removes the model. These retrospective estimates depend on an analyst's scenario and are pending independent review.

**Dated ownership and awards.** Require the verified allocation at both balance dates, the interim parent bridge and common EPS tie, and a reviewed continuity assessment. Recheck every available material event and each linked receipt before valuation. Capacity starts on the effective date, with no shares added to the denominator. The award count roll is opening plus grants less vesting and forfeitures. Employee purchase flows are separate. Annual issued common units are the anchor for net delivery. No exact count of shares withheld for taxes follows from subtracting rounded flows. Estimate a steady vesting pipeline with replacement of eligible forfeitures. Test reserve consumption at the annual vesting pace from effectiveness through the explicit horizon against new capacity alone. This is a sufficiency scenario, not the administrator's current plan balance.

Hold annual units constant after the latest cover count, with annual vesting and purchase activity at the disclosed pace. Unit costs, exercise proceeds, compensation credits, withholding cash and other signed changes scale with pre-offering earnings. Estimate program replacement outlay from net units delivered times historical program cost per share. Charge employee withholding cash separately, using the independently disclosed rounded amount. Compare with the prior blended debit. Preserve the difference between reported precision and the ledger. Earnings already reflect compensation expense. Future economic earnings equal net income plus proceeds, compensation credit and other signed direct entries, less replacement purchases and withholding. The stub adds the estimated cost of retiring the net share decline to the cover. No second dilution charge.

**Debt.** Treat multiple documents as vintages of one offering. Tie each face amount and maturity to the governing instrument and the pricing, issued and final terms. Validate dollar payment, seniority and denomination-only exchange rights. Reserve estimated net proceeds against the debt. No change to common capital on issuance. No deduction of principal from an equity valuation. Proceeds and accreted discounts repay par on maturity, without refinancing or a continuing return on redeemed balances.

Use contractual 30/360 for fixed coupons and elapsed days / 360 for floating coupons from settlement to the decision boundary (end excluded), then annual buckets ending at the decision anniversary or earlier maturity. The SOFR index observation dates precede the respective interest-period boundaries by two US government securities business days. A realized reset would require both indices and the actual observation-day count. The forecast instead assumes the same annualized compounded index rate at each quarterly reset under this shift, plus the contractual spread. The short benchmark Treasury yield in the pricing sheet proxies the index and deployment return. No realized fixing or deployment is claimed. Test idle proceeds and a higher flat reset using the highest supplied benchmark. Amortize discounts and fees straight-line to maturity, allocating other costs by face. This estimates economic carry and does not reproduce an effective-interest ledger. Apply the observed quarterly effective tax rate as a marginal proxy. Yield on net proceeds accrues on actual/365. No interest is credited on accumulated cost recovery. Tax deductibility, capitalization, early redemption and realized reinvestment remain uncertain.

Post-tax carry changes stub earnings and book. Thereafter it changes net income and distributions together. Retained operating reinvestment stays separate. Value the remaining carry through each maturity, including after the explicit years. Discount year-end buckets. No perpetuity is applied to incremental debt.

**Continuing economics.** Preserve explicit reinvestment and the stress on after-tax investment returns. Limit growth by both measured book return and matched quarterly growth over economic retention. The base assumes half the excess incremental return over the hurdle. Reprice the same base at both bounds. The low case expires after the explicit years. Base residuals fade linearly to zero over the next five years. Upside holds the last residual flat. For a fade lasting N years, year k earns (N−k)/N times the last pre-financing residual above the charge. All three continuation alternatives are shown on each path. Repricing holds the five explicit business flows fixed and resets the terminal charge. A direct geometric projection separately discounts normalized distributions, terminal payments and the financing stream. This verifies matched arithmetic, not the economic assumptions. The reported terminal fraction includes the discounted financing runoff.

## Dated purchase comparison

The [entry policy](ADR-008.md) operates on eligible common forecasts only. `common-screen-2` holds the `reviewed-common-2` paths, a separate `entry-1` assessment and an optional chronological bridge. A price can support an independent required EPS calculation without qualifying an intrinsic estimate. An unresolved claim or event cannot yield a purchase decision.

Let L be downside, B base, P the matching permitted close and m the explicit margin. Compare P to C = L × (1 − m) at full input precision, inclusive. The whole-cent maximum truncates positive C downward. The signed discount (B − P)/B and potential price return (B − P)/P use different denominators. The latter excludes dividends and has no assumed realization date. A missing personal margin leaves the comparison visible but the verdict unavailable. The demonstration explicitly selects m = 20%.

The distance change equals (L₂ − L₁)(1 − m₁) − L₂(m₂ − m₁) − (P₂ − P₁). Both threshold and distance reconcile before rounding. Suppress the price term and distance if either quote is unavailable. For a retain-to-strip change, revalue the later inputs with the earlier investment election. Attribute that difference from the first base to updated evidence and forecast assumptions jointly, then isolate the later election. This order matters. It does not identify a unique causal split between new accounting facts and forecast judgments. See the [private verification protocol](BENCHMARK.md#paired-purchase-demonstration).

## Frozen common attribution

The [audit](PENMAN-AUDIT.md) identifies the common claim, income, opening equity charge and clean surplus bridge. The fitted horizon, award and debt proxies and attribution order are project judgments. Run `--attribute` with a reviewed thesis. This optional analysis neither selects a scenario nor promotes the method.

| Input group | Status and interpretation |
|---|---|
| Annual income, declarations, issue proceeds, capital credits, other signed direct movements and volumes | Reported in annual statements and reconciled changes. Their future proportional recurrence is an election. |
| Program shares and costs, vesting, employee purchases, withholding, reserve, settlement terms | Reported at source precision. Cost per unit is inferred. Prior blended unit cost remains a challenge. Future delivery, cost scaling and offset are elections. Actual future forfeitures, future withholding counts and exact grant dates are unsupported. |
| Parent book, September shares, cover shares and entitlement | Reported balances and dates with separate claim and interim checks. Stub days are calculated. The unreported closing balance uses an explicit accrual and retirement proxy. |
| Common trailing income, after-tax adjustment, core quarters and stress | Derived from available annual and interim disclosures. Persistence, the larger observed loss as a stress and no directional OCI drift are judgments. No later investment decomposition is backfilled. |
| New debt | Face, coupons, payment conventions and pricing from the governing terms. Net proceeds include estimated costs. Carry is inferred under elected deployment, tax and reset proxies. Actual deployment, future resets, refinancing and effective interest expense remain unknown. |
| Payout, reinvestment, profitability and terminal policy | Historical ratio, measured return and quarterly growth are derived. Constant payout, future capital productivity, midpoint, hurdle, horizon and continuation are assumptions. Excess income and charge are identities conditional on those inputs. |
| Close and margin | Separately permissioned observation and explicit investor or demonstration choice. Neither enters attribution of intrinsic value. |

Rebuild each forward object and compare to its frozen identity. Reconcile decision book, discounted explicit residuals, underlying continuing premium and financing beyond the horizon per share. Separately discount forecast dividends, then work backward from a level book after the finite fade, or capitalize constant distributions under persistence. Include post-horizon debt cash flows once. Show even the final arithmetic residual. This cross-check shares the forecast economics.

For the retain-to-strip pair, first reproduce the later retain case. Vary one group at a time against the earlier retain forecast. Disclosures change book, income anchor including stress, annual income, declarations and other direct movements. Timing changes only days in the stub. Dilution includes the cover basis and the entire linked award settlement bundle. Financing imports the later schedule including its own stub. Forecast changes the marginal return. The unchanged rate, horizon and continuation are held fixed. Cross-date combinations are diagnostic sensitivities with no historical standing.

Verify both endpoints, compute joint change less isolated effects as interaction, then switch the later investment treatment with its own recalculated returns. Show remaining unexplained change. This ordering puts interactions with the investment judgment in that final step. Close minus each estimate measures the within-date gap. Its base change equals the market move less the base change. The price gap alone cannot identify market beliefs.

## Competition and reinvestment challenge

The optional `--challenge` runs [the declared alternatives](BENCHMARK.md#frozen-forecast-challenge) after rechecking the original pair. Within each date keep base starting earnings and the decision bridge. Use two dividend policies, three marginal returns, three equity hurdles and three tails. Substitute the latest quarterly declaration divided by reported quarterly income as a prospective payout stress. Leave the source quarter intact. Payout and retained investment cannot both vary independently at fixed owner earnings. Recompute reinvestment and its effect on following income together. Compare marginal profitability at the original hurdle, midpoint and measured cap. Report when implied growth exceeds recent earnings growth.

Holding each explicit path fixed, changing the discount rate changes charges and the hurdle earnings on terminal book. Termination means expiry of excess profits, with ordinary returns continuing. The finite tail fades residual income over five years. Flat continuation keeps the year-five excess constant. Hold the dated financing schedule through maturity across all three. The matched distribution calculation checks arithmetic only. Run separate single substitutions with the earlier award cost proxy, with the incremental issue removed where present, and with the later investment effect retained where identified.

Only after freezing the grid, compare an authorized close with the base path under expiry E and flat continuation F. At a fraction w of final operating excess held forever, value is E + w(F − E). This question bounds w between zero and one. The debt runoff is already in both endpoints. A nonzero slope gives at most one admissible solution. An equal endpoint matching price leaves all fractions possible and the parameter unidentified. A price outside the closed interval has no solution. Check the price of an identified fraction before display. The fraction is an implied terminal assumption, not a forecast or a duration. Do not infer a growth rate or investor discount rate from it.

The maximum completed diagnostic value tests whether even a favorable case could reach the minimum downside under the selected policy. It cannot replace an eligible downside. Changing a hurdle, payout or duration does not alter either saved forecast. The experiment cannot establish a predictive edge.

## Reverse residual growth

The [review equation](reviews/10310c9/README.md#what-changed-in-the-valuation) asks a conditional question after freezing the business path. `--residual-growth` implies `--challenge`. Use the freshly eligible matched price only after computing every forward path. Recheck the assessment and report permissions on replay. The reverse question is optional and never changes the purchase screen.

Let E be per-share expiry including all financing runoff. Let F be the value with the same business residual continuing flat and all other cash flows unchanged. Let r be the annual equity hurdle and P the permitted close. Remove financing from the last explicit residual. For five explicit years, K = r(F − E) is the year-five business residual per share discounted five periods. The first continuing residual arrives in year six and equals the undiscounted year-five business residual times (1 + g).

```text
P = E + K (1 + g) / (r − g)
g = [r (P − E) − K] / [P − E + K]
```

Require r > 0, 0 < E < F, P > E and −1 < g < r. The derivative K(1 + r)/(r − g)² is positive. The open range runs from E to infinity, so an admissible solution is unique. At P = F the answer is zero. P = E is excluded. Evaluate at 96 decimal digits and substitute the represented solution into the original equation. Withhold when the absolute error reaches one cent, a denominator degenerates, precision is lost at the boundary or a required input is invalid.

### Finite reinvestment check

Reuse the five explicit years and entire financing schedule, including flows after the business horizon. Independently reprice expiry, finite fade and flat persistence. Extend the original marginal return and declared payout for one additional interval equal to the original fade length, then expire the business spread. This stress keeps direct equity movements, replacement and withholding, the capital charge on opening book and clean surplus. The extra years are an assumption. In particular the extension does not prove fresh award capacity. Check dividends plus discounted terminal book and remaining financing against the residual approach.

For year-five business residual R and retained book I, the first change in residual at incremental return i is (i − r)I. The reverse case would require i = r + gR/I for the first step. This does not make g sustainable. A flat terminal book paying out all earnings has no internal reinvestment to fund a growing residual. Persistent improvements in margins, economic productivity or a different retention and return path would need separate evidence. The implied rate measures growth after the equity charge, distinct from EPS growth, investor beliefs or an expected investment return.

## Fiscal-end research

The opt-in `valuation.fiscal` method is a restricted annual application of the [reviewed common forecast](#reviewed-common-forecast). It begins with reported common book and the fiscal closing share count. The first forecast period is a full year. The later filing date is the earliest information date for that balance. No return is imputed from fiscal end to filing or from filing to a trading session.

The initial earnings anchor is reported annual common income. Financing already in earnings is retained. Unmodeled material financing effects, competing participation, acquisition deliveries or unsupported nonrecurring adjustments require abstention. The narrow supported election repeats the declared dividend fraction. Annual issuance and replacements offset at constant units. Separate program spending per share from withholding and count compensation credits, proceeds and other direct flows once. Replacement cost per unit scales with income. Incremental economic earnings equal the chosen marginal return times reinvested economic income. Each year subtract the equity hurdle times opening book to obtain residual earnings. Carry forward closing book after distributions. Compare discounted residuals plus opening book to the separate distribution calculation within one cent per share.

The analyst supplies three ordered hurdles and three ordered incremental returns, an explicit horizon of two to ten years and a fade period of at least two years within that horizon. At the central hurdle the downside premium expires, the base premium fades and the upside premium persists at constant book. The two other hurdles test sensitivity. These are explicit experimental choices. Only positive reinvestment and terminal premium are supported. A fixed settlement pipeline and durable returns remain analyst judgments.

`--fiscal-thesis` accepts a digest-named mapping by the emitted fiscal evidence key. Each entry must bind `basis`, `as_of`, `available` and `method`, and supply `hurdle_basis`, `uncertainty`, `policy` and `decisions`. Policy fields are `years`, `fade`, `rates` and `increments`. Decimal inputs are strings. Each treatment in `valuation.fiscal.ELECTIONS` requires the exact election, resolved status, a rationale and unique normalized annual source locator. Capacity also requires reviewed available shares. Citations establish source presence. The reviewer remains responsible for economic relevance and sufficiency. The code does not infer capacity from historical vesting. No approval follows from arithmetic parity.

## Dated output dependencies

For the one-year, level residual stream let B be beginning common equity, E reviewed next-year common earnings, D modeled payout, S positive supported raw units, r the annual hurdle and F the ACT/365 carry factor. End book is B + E − D. Capital charge is rB, residual R = E − rB and level anchor A = B + R/r = E/r. Price is absent. The dated unit estimate is V = FA/S − L, where L represents only supported detached claims translated to cutoff per share. An unchanged claim needs evidence too. Never deduct a declaration twice.

For compatible raw close P, opening equivalent Q = (P + L)/F and g = r − (R/S)/(Q − B/S). Require a valid domain and independently reprice. This is residual growth. At fixed E, S, r, F and L, book alone cancels from V but changes R and generally g. For joint uncertainty recompute F′E′/(r′S′) − L′ − V on supportable joint states. Without bounds for allocation and dilution there is no credible per-unit range.

For incremental return i above r the incremental investment needed for next-period residual growth is gR/(i − r). Check its funding against earnings and payout. Test finite growth followed by a level stream separately, distinguishing a crossing from an impossible path or search exhaustion. A history of comparable profitability, capital requirements and financing is a separate test of economic plausibility. See [dependency audit](PENMAN-AUDIT.md#r16-22-dated-output-dependency-audit).
