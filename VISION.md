# Research vision

**What growth am I paying for, and can this business sustain it?**

AccountingForValuation starts with what a business has reported. Estimate what its existing earnings power supports, uncover what else the quoted price requires and test those expectations against the economics of the business. An investor should be able to reopen that assessment years later and challenge it using only evidence available at the time.

AccountingForValuation aims to make that research free to run locally, open to inspection and reproducible by another analyst. Stephen Penman’s *Accounting for Value* is the starting point. The [methodology](docs/METHODOLOGY.md) documents the calculations and the assumptions we own.

This is a direction for the project. See [current capabilities](docs/STATUS.md) for what works today, the [roadmap](ROADMAP.md) for priorities and the [backlog](BACKLOG.md) for authorized implementation work under the [project rules](AGENTS.md).

## Long-term investment reviews

The unit of work is a dated review of a business. Start with one ticker. Ask how much common shareholders can earn sustainably, what management earns on retained capital and how much future improvement the price assumes. Explain the risks to that view and the evidence that would change it.

- **Annual review.** Reassess earning power, accounting quality, competitive position and capital allocation through a business cycle. Use ten to twenty years where comparable evidence exists. Show the actual span, breaks in comparability and gaps.
- **Interim review.** Revisit the thesis after quarterly filings, amendments or material events. Identify which assumptions changed. Compare subsequent results with what the earlier price required, keeping the original evidence, expectations and uncertainties intact.
- **Price check.** On request, compare the frozen estimate with an eligible dated close on a compatible basis. A weekly check is optional. A price move alone changes the growth required to justify the price. It leaves the accounts and the forward estimate unchanged.

Refresh in local batches when the investor chooses. Exclude streaming quotes, polling, trading alerts, order execution and brokerage connections. An investor can still study the business without a price.

**Priority test for new work.** Does it improve the evidence, the valuation, the interpretation of price or the ability to reproduce the review? Give [reusable financials](docs/ADR-013.md) priority over adding more tickers, models or infrastructure. Judge progress by how often a new investor can get a defensible answer and understand its limits.

<a id="a-weekly-watchlist-that-remembers-what-we-learned"></a>

## What the watchlist should remember

Keep a dated research history. Show what changed, why it matters and which businesses deserve a closer look.

Keep each company's reporting details in a [versioned configuration file](ARCHITECTURE.md#company-profiles-and-refresh). Save the evidence behind a special treatment, when it applies and what would invalidate it. A later filing should reuse sound judgments and flag only the ones that need attention. All companies share the same valuation logic.

Expect hands-on onboarding for roughly the first hundred companies. This is a planning assumption, never a quota or a reason to defer automation. Record why each unfamiliar presentation needed attention. When the same pattern appears elsewhere, test what can be reused, retain the exceptions and measure the work saved on the next filing. The goal is for a familiar case to pass automatically and an unfamiliar case to arrive with the evidence needed for review.

Preserve [facts, dimensions and relationships](ARCHITECTURE.md#facts-dimensions-and-relationships) as we onboard each company. An analyst should be able to trace a watchlist number to the correct issuer, security, period, filing and judgment. These identities and definitions will support a future semantic model and ontology.

## How to read a price

1. **Start with the accounts.** Reconcile the common shareholder's claim, book value, earnings, share count and distributions. Show the reported figures alongside each normalization, its source and its effect. Let the reader reject a judgment.
2. **Estimate an anchor before looking at price.** Add to book value the capitalized earnings above the required return on that book. Assume those residual earnings remain level. This is a conditional reference value. Sustainable earnings, persistence and the investor's required return are judgments. Zero growth in residual earnings can coexist with growing sales or EPS.
3. **Work backwards from the quote.** Show the premium or discount to that anchor in dollars and as a share of price. A price admits many combinations of growth, risk and duration. Explain what must hold under each stated assumption and check that the calculation reproduces the quote. A premium alone cannot establish overvaluation.
4. **Challenge the implied economics.** How long would exceptional returns have to last? What investment, margins and returns on new capital would fund the growth? Compare these requirements with the company's history. Show the strongest contrary evidence, what a future filing could resolve and when the evidence is insufficient.

## A limited role for forecasting

Forecasting supports the estimate of current earnings power. Use the latest eligible annual and interim reports and a transparent one-year estimate where needed. Extend to a second year only for a specific, documented reason. Keep longer projections available as separately labeled scenarios. Never tune the anchor to the quote.

Keep reported facts, accounting judgments, investor assumptions, forward estimates and market-implied expectations separately inspectable. The investor can change the required return without rewriting the underlying facts. A new forecasting method must earn its place through point-in-time tests against a simple baseline. The core assessment must remain reproducible offline without a forecasting service.

## Four questions for every assessment

1. **What do we know?** Trace reported amounts to filing contexts. Show adjustments, missing evidence, forecast assumptions and the earnings implied by the dated price.
2. **What changed?** Separate revisions, share changes, judgments, time, forecasts and price. Show the contribution of each where measurable and disclose any remainder.
3. **What is comparable?** Identify businesses or segments that were peers on that date. Explain how differences in business mix, financing, risk, reinvestment and accounting affect the comparison.
4. **What could prove us wrong?** Show supporting and contradictory evidence. Let the investor change one assumption, save a separate scenario and recover the original result.

## A future research session

A retailer trades below two peers. The investor opens the dated assessment and sees the operating profit implied by the price. The comparison explains why those peers were selected, which segments overlap, and whether fiscal periods and lease accounting align. A discount to peers alone cannot establish intrinsic undervaluation.

Management describes a rise in distribution costs as temporary. A second disclosure available by the cutoff suggests costs may persist. The investor can inspect both sources and run a persistent-cost scenario. The report shows how much the valuation changes and what remains uncertain. Later disclosures belong to a new assessment.

## How the project could grow

| When the question arises | Smallest useful experiment | What would justify continuing |
|---|---|---|
| Two engines or reports use the same metric | Use a shared definition and read-only views over versioned fundamentals and results. Specify units, timing, scope and aggregation. | A contributor can trace both outputs to the same tested calculation and explain any legitimate differences. |
| Analysts have a credible peer group | Freeze a small, dated comparison set. Represent issuer, segment, security and peer relationships explicitly, including membership dates and exclusions. | Replay reproduces the comparison without introducing today’s constituents or counting a segment twice. |
| Market conditions matter to a thesis | Attach economic releases by observation period, release time and revision vintage. | A later revision leaves the historical comparison intact. |
| Investors need qualitative context | Link permitted passages from filings or other disclosures to the relevant entity, metric and period. Preserve attribution, dates and access restrictions. | Readers can inspect competing explanations and distinguish management claims from measured effects. |
| Researchers need help exploring that evidence | Let an assistant query approved measures, retrieve eligible evidence and propose a separately recorded scenario. | Every number is reproducible, every material claim has a source, and removing the assistant leaves the calculation unchanged. |

## Principles that should survive growth

- Keep reported facts, accounting judgments, model outputs, relative comparisons and interpretations distinguishable. Withhold unsupported conclusions.
- Let contributors add methods against shared fundamentals and forecasts. Explain disagreements on matched inputs. Preserve prior assessments when definitions change.
- Maintain read-only dimensional views over versioned evidence and results. Keep metric meaning and dated relationships portable. A semantic layer or ontology should remain usable without a particular cloud, database or AI provider.
- Keep the [shared assessment contract](docs/ADR-004.md) usable offline. Any future batch, web or mobile client should consume the same authorized results and respect data permissions.

Promote an idea to the roadmap when there is a concrete investor question and a way to test the answer. This page creates no implementation tasks.
