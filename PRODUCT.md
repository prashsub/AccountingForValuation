# The question behind the scanner

A long-term investor wants to know what one common share is worth under defensible assumptions, what price would leave a sufficient margin of safety, and whether the current quote qualifies. Show the earnings the market price requires and why the answer changed since the previous filing.

The first audience is an individual maintaining a small watchlist. A second analyst should be able to challenge one assumption, rerun the comparison offline and independently reproduce the original result.

## What a useful assessment shows

1. **Evidence.** Issuer, share class, fiscal period, as-of date, publication and observation times, units, filing references, quote date and unresolved conflicts.
2. **Judgment.** Reported and adjusted amounts side by side, rationale, taxes, effects on retained equity or operating capital, and a way to reverse the change.
3. **Expectations.** Explicit forecast and reinvestment assumptions, applicable methods, sensitivity to hurdle and continuation, and the growth or return implied by the price when identifiable.
4. **Decision.** Show the dated intrinsic value per share, downside and upside scenarios, matching quote, discount or premium, required margin of safety and maximum entry price. Explain whether the investor’s rule passes, fails or lacks evidence. Show what would change that result. A scenario range carries no probability guarantee. See the planned [purchase screen](docs/ADR-008.md).
5. **Change.** Reproduce the prior result, then isolate filing revisions, judgments, share changes, time, forecast, price and policy. Show unsupported attribution as unexplained.

## Next real-company demonstration

Use two historical cutoffs for the same company. Start with verified earnings, update through any eligible interim, challenge persistence, value the common claim independently of price and then apply the investor’s rule. Show the next unresolved input if a step is unavailable. Demonstrate a different issuer where a competing claim limits the conclusion. Keep research outputs and qualifying full valuations separately counted. See [M11](ACCEPTANCE.md#m11-intrinsic-value-and-entry-price).

## First public demonstration

Use a synthetic operating issuer observed over two filing dates and an amendment. Replay the earlier assessment, examine the amended period, reverse an exclusion and compare two independently calculated values on matched economics. Include an unsupported bank and an issuer with an unresolved claim. A new contributor should reproduce this without credentials, network access after installation or a cloud account.

Keep the Penman-style accounting anchor and challenge price with explicit assumptions. Treat durable returns on incremental capital, maintenance spending, leverage, dilution and capital allocation as questions to substantiate. Qualitative Buffett-style observations need evidence and uncertainty. Avoid scoring a moat from an arbitrary ratio or claiming full fidelity to a text without verification.

## Scope and open-source positioning

Begin with periodic US operating-company analysis, common shares and dated raw USD quotes. Keep broad sector coverage, intraday trading, execution, automatic investment recommendations and paid infrastructure outside this release. The local demo stays free to run. Cloud deployment is optional.

The proposed differentiator is a reproducible comparison across filings, reversible decisions and multiple methods. Existing projects overlap. Demonstrate the workflow and publish limitations before making competitive claims. See [reuse decisions](docs/REUSE.md) and [current capabilities](docs/STATUS.md).
