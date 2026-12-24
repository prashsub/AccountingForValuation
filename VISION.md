# Research vision

An investor should be able to reopen a valuation years later, see what the price required the business to earn, and challenge the conclusion using only evidence available at the time.

AccountingForValuation aims to make that research free to run locally, open to inspection and reproducible by another analyst. Stephen Penman’s *Accounting for Value* is the starting point. The [methodology](docs/METHODOLOGY.md) documents the calculations and the assumptions we own.

This is a direction for the project. See [current capabilities](docs/STATUS.md) for what works today, the [roadmap](ROADMAP.md) for priorities and the [backlog](BACKLOG.md) for authorized implementation work under the [project rules](AGENTS.md).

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
- Build a dimensional model as a read-only view over evidence and results if research questions warrant it. Keep metric meaning and dated relationships portable. A semantic layer or ontology should remain usable without a particular cloud, database or AI provider.
- Keep the [shared assessment contract](docs/ADR-004.md) usable offline. Any future batch, web or mobile client should consume the same authorized results and respect data permissions.

Revisit these questions after the Penman audit. Promote an idea to the roadmap when there is a concrete investor question and a way to test the answer. This page creates no implementation tasks.
