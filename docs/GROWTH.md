# What growth is in the price?

Opt-in individual research for one operating common claim under [ADR 011](ADR-011.md). No personal hurdle, purchase rule or verified allocation. Keep subscriptions, receipts, inventories and results private. The [five-year study](TICKER.md) remains available unchanged without the option.

## Local setup

Start from a private copy of the [business profile](TICKER.md#business-experiment-before-price) for each date, with annual and Q1 evidence, hashes and an output folder separate from prior runs. The annual feed must be quote-free and permit metrics. Set `quarter_store` to an absolute directory named `quarters`. Stage each already captured inline primary once with the existing EdgarTools 6.7.0 reader, offline. In a local environment with the project and optional readers installed, use the following Python with `AFV_PROFILE` pointing to the new private copy.

```python
import json, os
from pathlib import Path
from valuation.annual_screen import read
from valuation.earnings_power import stage
path = Path(os.environ["AFV_PROFILE"])
cfg = read(path)
for p in cfg["profiles"]:
    p["inventory_id"] = stage(cfg, p)
path.write_text(json.dumps(cfg, indent=2), encoding="utf8")
```

For subsequent runs the wheel needs the existing optional lxml reader. Check the pinned receipt, content address, issuer, periods, contexts and presentation cells each time. The private profile and staged digests are part of the local trust boundary.

```powershell
valuation evaluate MSFT --as-of 2025-12-19 --growth
valuation evaluate MSFT --as-of 2026-12-18 --growth
```

Inspect the HTML and adjacent JSON under `growth` in the configured output. The forward record is content-addressed independently of market comparison. The history store retains private vintages. Refresh by rerunning. Do not rely on an old static export after a failure or permissions change.

## Interim bridge

Use the original [annual and quarter dates](TICKER.md#two-original-information-sets) and [review controls](reviews/46f3437/README.md). The following are retrospective public-as-known calculations using only permitted inputs. Availability differs from local observation time. The later annual outcome is outside the earlier forecast.

- For each additive flow remove the comparable first quarter from the annual filing and insert the newly reported quarter. This also describes a simple full fiscal year if demand, capacity and operating margins in the remaining nine months repeat the prior nine months. The prior model required remaining sales to shrink 5.59% and 5.75%, with operating income shrinking 11.67% and 9.58%. The updated fiscal sales baselines are 293.812 and 346.445 billion USD. No extra quarter is added to that sum.
- Use September balances. Verify both common numerators, EPS and awards. Reconcile opening book plus income, OCI and direct equity movements less net distributions to closing book for each quarter and the trailing interval. Equity distributions use declarations and retirement debits less issuance proceeds. Keep actual cash outflows and their timing differences separately. Exact program counts and rounded endpoint shares bound implied net issues to within one million shares of the displayed estimate. They cannot establish gross settlement counts.
- Model one year starting at September close. Hold the latest trailing operating level, including the observed cost structure, to avoid extrapolating high first-quarter growth. Normalize the volatile nonoperating component to its trailing three-annual median and use the pooled effective tax rate. Apply the annual [replacement bridge](TICKER.md#business-experiment-before-price) in proportion to revenue. Dividends repeat trailing equity declarations. Retention adds to book. No second charge for already expensed depreciation or compensation. Hold shares constant through replacement. The central estimate is conditional on stable unit economics and adequate capacity.
- Show repetition of reported income separately. The original 2025 annual filing lacks the full after-tax investment reconciliation. Only its latest Q1 exclusion can be stressed directly here. For 2026 the reconciled trailing sensitivity is USD 134.375 billion before replacement, versus reported 142.631 billion. Preserve the original prior quarter, signed adjustments and reversal. No second tax or additional asset credit. These alternatives never stack on the normalized operating case.
- September book already excludes the declared December payment. From September close to the decision date assume the same ex-payable continuing claim with no further entitlement change. Use actual days over 365. Do not charge for the June payable again. The Q1 period is observed, outside the forward charge. An uncovered bridge cannot support a comparison. A changed share basis, material subsequent financing effect or challenged class allocation requires reassessment.

## Price-independent anchor

In the private configuration add `persistence` keyed by each decision date. For each key supply `version` equal to `level-residual-1`, `assumed` true, a documented `reason`, the Q1 `accession` and matching `cutoff`. Without the scoped judgment the forward earnings remain visible and the anchor is withheld. The version encodes a conditional scenario. Recurring operating revenue supports testing persistence. Competition and rising infrastructure costs argue against taking it for granted.

Let B be the common book proxy at September close, E estimated owner earnings for the next twelve months and r the annual nominal required return. Charge beginning book once. With first residual RE = E − rB due in one year, assume the same dollar excess every year thereafter. The shared kernel evaluates the first payout and continuation. Independently check A = B + RE/r = E/r on the same date. Retention can still increase book and earnings if the incremental funds earn exactly r. This benchmark requires neither flat reported EPS nor growth of excess earnings.

Use the same economic inputs across the three R2 research hurdles. Recompute the charge and residual for each. Divide by September ending shares, distinct from the interim EPS weights. Carry the ex-payable anchor by (1 + r) raised to the actual days divided by 365, for 80 and 79 days. The first period already includes the time from September to December. This bridge is conditional on no other material change to the continuing claim. Freeze before reading price. The annual five-year experiment remains a different policy and timing basis.

## Reading the price after freezing

Point the optional `market` setting to the same local pinned manifest as R2. Only a permitted raw close for the decision session, same security, currency and split history can join. The resolver rechecks source evidence. Missing or incompatible observations leave the accounting report intact. Neither price nor the market location enters the stored forward object.

With carry F and raw close Q, signed gap = Q − FA. Its fraction uses Q as denominator. The bridge is B + RE/r + (F − 1)A + gap, per share. At the book date P = Q/F. For positive RE and P above B, g = r − RE/(P − B). Year one is fixed. Growth of dollar residual earnings begins in year two. Neither the share count nor a second sales or EPS forecast is solved. This differs from inverting the last year of the R2 explicit path.

Reuse the shared inverse with the full convergent interval −1 < g < r and the existing minimum spread and conditioning checks. Refuse a denominator within a half-cent of book at the quote date, an unsupported sign, nonpositive residual or failed repricing. The distribution check discounts year-one payout plus closing book and the continuation premium, then reapplies F. Require absolute dated error below USD 0.01 per share. A small spread implies large valuation exposure to persistence, even if the arithmetic is stable.

## What would fund the premium?

The `funding` experiment assumes an unchanged existing earnings base. Reinvest I at the end of year one at constant incremental common return R. Then B₁ = B + I, E₂ = E + RI and ΔRE = (R − r)I = gRE. Year-two earnings here are an algebraic requirement only. The same spread must apply to each additional tranche. Use the hurdle as a no-spread control and round 15%, 20%, 25% return sensitivities, independent of price or historical fit. Withhold expansion for negative g, nonpositive residuals or insufficient spread.

Test I/E against first-year retention. Distribute E − I net. Compare I to E less the original dividend, and separately to all E. Excess over the former requires reducing payout or financing. Excess over the latter requires external capital even without dividends. Reconcile changed closing equity before charging it. These counterfactual payouts replace the forecast payout, never supplement it. With continuing positive growth, successive investments grow at g. Earnings include R times prior accumulated investment. Hence I/E tends to g/R. Realized returns, liquidity and dilution require separate evidence.

## A finite alternative

Test annual residual growth of 5%, 8%, 10%, 12%, 15%, 20% and 25% for up to 100 increases. These are duration sensitivities, without a promised funding source. With the first annual residual fixed, the nth increase starts at n + 1. Relative to stopping one year earlier it adds RE × g × (1 + g)^(n − 1) / [r × (1 + r)^n] at opening. Apply the common carry. Independently discount the first n residuals and capitalize the next residual at n for both adjacent durations. Report the first crossing, never an interpolated company lifetime. Below r a positive growth phase has a strict perpetual upper bound. At or above r the finite sequence has no such bound. Failure to cross by 100 alone means unresolved. A sufficient anchor requires zero increases.

## Sustainability and change

`valuation/sustainability.py` uses the pinned annual fact and submission exports already verified in `operating_history.py`. Match concepts, units, end, start, form, accession and filing date. Use opening parent equity from the same filing, verifying the chain. An earlier comparative can extend a window only from the later filing's availability. FY2020 comes from the FY2021 10-K (0001564590-21-039151). The two cutoffs support FY2022–25 and FY2023–26 three-year intervals and FY2020–25 and FY2021–26 five-year intervals. The earliest supported point is FY2020. Ten intervals would require FY2015 and FY2016 starting results respectively and their opening equity. Shorter tests stay visible.

At each hurdle charge opening equity to both reported annual income and a recast income series. The latter applies the same dated net carry in dollars, pooled tax and net replacement per sales used in the forward estimate to each year's actual operating income and sales. This isolates operating development on a uniform assumption within each study. It cannot recover historical economic profit, exact dilution or a forecast made years ago. Compare the September trailing and forward residual separately. Charging the newer balance can lower forward residual earnings even with unchanged recast income.

Require positive residuals throughout for the n-interval compound rate. Incremental equity return = change in dollar earnings divided by change in **opening** book where that change is positive. Compare with r + gRE/(E − dividend) assuming all forecast retention is invested. For a specified R the required next operating margin at unchanged sales equals [(E₂ − replacement)/(1 − tax) − carry]/sales. Neither test forecasts the next year's demand. Distinguish historical funding after cash capex and net payments to equity from retained book. Check acquisition goodwill, leverage, shares and investment adjustments before interpreting ratios. Productivity of recent spending, acquisition-adjusted profit and long-run persistence remain unresolved.

Set `compare_with` in the private profile to `{"2026-12-18": "2025-12-19"}`. The later command independently rebuilds and freezes the earlier report using its dated evidence and current permissions. `growth_changes.py` holds hurdle and persistence fixed, updates earnings components, then shares and elapsed days. Book cancels in E/r but affects the residual and inverse. Report price change less anchor change and both remainders. No attribution to a unique cause of market movements.

To verify, use the installed commands above outside the checkout. Run the later date first in a fresh output folder, then the earlier. Compare both HTML and JSON bytes with the original exports. Remove `market` from a private copy and rerun both. Check identical forward hashes, no price or inverse and no price change. Run without `--growth` with the original R2 configuration for the five-year paths. No private inputs or exports ship in the package.
