# The question behind the scanner

A long-term investor wants to understand what one common share is worth under defensible assumptions and what future performance the price requires. [Revisit the business](VISION.md#long-term-investment-reviews) as evidence changes. Explain which changes came from the business, the analyst's judgments or the price.

**Core outcome.** Enter one ticker and a review date locally, reuse persisted filings and financials, and trace a Penman estimate to reported evidence. Compare with the latest compatible permitted close available by the cutoff. Show its session, age and basis. Explain whether reinvestment, returns and duration look plausible. A dated estimate without a usable quote remains useful. Identify exactly what prevents a fuller answer.

The first audience is an individual maintaining a small watchlist. A second analyst should be able to challenge one assumption, rerun the comparison offline and independently reproduce the original result.

## From first request to the next filing

Follow the [product charter](CHARTER.md). The first request should need only a ticker and cutoff after provider setup. Preserve a private profile for every verified issuer, explain any assistance needed and resume from the stored evidence. A later filing reopens affected judgments. Other valuation methods consume the same financials. Use the governed investment application for the first owner review and retain a free local path.

## What a useful assessment shows

1. **Evidence.** Issuer, share class, fiscal period, as-of date, publication and observation times, units, filing references, quote date and unresolved conflicts.
2. **Judgment.** Reported and adjusted amounts side by side, rationale, taxes, effects on retained equity or operating capital, and a way to reverse the change.
3. **Expectations.** Explicit forecast and reinvestment assumptions, applicable methods, sensitivity to hurdle and continuation, and the growth or return implied by the price when identifiable.
4. **Separate purchase decision.** Only where the independent purchase gates permit it, show the dated intrinsic value per share, downside and upside scenarios, matching quote, discount or premium, required margin of safety and maximum entry price. Explain whether the investor’s rule passes, fails or lacks evidence. Show what would change that result. A scenario range carries no probability guarantee. See the planned [purchase screen](docs/ADR-008.md).
5. **Change.** Reproduce the prior result, then isolate filing revisions, judgments, share changes, time, forecast, price and policy. Show unsupported attribution as unexplained.

## Next real-company demonstration

The [reset](ROADMAP.md#priorities) starts with a single real ticker. Enter an as-of date and use a local profile to obtain a price-independent Penman residual earnings range, a matched price where permitted, drivers, assumptions, uncertainty and the change since the previous report. A useful first answer can be provisional. Show whether the observed price is below, inside or above the modeled range only where comparison is defensible. Report a specific gap elsewhere.

R1 builds the repeatable workflow. R2 challenges Microsoft at two dates without targeting its price. A profile captures dated knowledge and source references. A new filing should only require fresh judgment when evidence or applicability changes. [Research levels](ARCHITECTURE.md#research-levels) separate screening, fundamental valuation and deep research. Keep indicative estimates out of the [purchase workflow](docs/ADR-008.md). Prior [Microsoft cases](docs/BENCHMARK.md#filing-history-recheck) remain historical experiments.

## First public demonstration

Use a synthetic operating issuer observed over two filing dates and an amendment. Replay the earlier assessment, examine the amended period, reverse an exclusion and compare two independently calculated values on matched economics. Include an unsupported bank and an issuer with an unresolved claim. A new contributor should reproduce this without credentials, network access after installation or a cloud account.

Keep the Penman-style accounting anchor and challenge price with explicit assumptions. Treat durable returns on incremental capital, maintenance spending, leverage, dilution and capital allocation as questions to substantiate. Qualitative Buffett-style observations need evidence and uncertainty. Avoid scoring a moat from an arbitrary ratio or claiming full fidelity to a text without verification.

## Scope and open-source positioning

Begin with periodic US operating-company analysis, common shares and dated raw USD quotes. Keep broad sector coverage, intraday trading, execution, automatic investment recommendations and paid infrastructure outside this release. The local demo stays free to run. Cloud deployment is optional.

The proposed differentiator is a reproducible comparison across filings, reversible decisions and multiple methods. Existing projects overlap. Demonstrate the workflow and publish limitations before making competitive claims. See [reuse decisions](docs/REUSE.md) and [current capabilities](docs/STATUS.md).
