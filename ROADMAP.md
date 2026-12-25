# Delivery roadmap

Use the [backlog](BACKLOG.md) for live status and [acceptance criteria](ACCEPTANCE.md) for proof. The [research vision](VISION.md) sets the investment question and the limits of forecasting. Milestones express outcomes. Independent tasks may proceed while a decision is pending. A milestone remains open until all its rows have evidence.

## Priorities

**What growth does the price require, and can the business sustain it?** Build on the completed R1 workflow and R2 experiments. Use Microsoft's 2025-12-19 and 2026-12-18 assessments to test a reusable method. Start with the accounts, freeze a price-independent anchor, then assess the economic demands of the quote. Keep the R2 five-year scenarios as controls. The [product decision](docs/ADR-011.md) keeps this analysis indicative. See [status](docs/STATUS.md) for shipped capabilities.

**Current scope covers R2.5 through R6.** Follow the [live queue](BACKLOG.md) and [proof requirements](ACCEPTANCE.md#r25-through-r6-delivery-rules). R2.5 uses task ID `R2-04` under the existing planner format. The [independent review](docs/reviews/46f3437/README.md) motivates the interim correction. Keep [M16](ACCEPTANCE.md#m16-restore-evidence-and-test-transfer) paused, its [known failures](docs/reviews/a3d1fcf/README.md) visible and every review, owner and release gate intact, including M11-08.

| Stage | Investor outcome | Evidence of progress |
|---|---|---|
| [R1 · One ticker](ACCEPTANCE.md#r1-01-one-ticker) | Evaluate one real operating company locally with one command. | An installed run produces a sourced indicative range, warnings and reusable HTML/JSON. Exercise an update, an ambiguous case and a refusal. |
| [R2 · Microsoft](ACCEPTANCE.md#r2-01-microsoft-evidence) | Understand the business assumptions behind two dated estimates. | Reconstruct the old path, produce a defensible independent range, show matched price comparisons where supported, challenge expectations and explain changes. Track missing comparisons explicitly. |
| [R2.5 · Interim evidence](ACCEPTANCE.md#r2-04-interim-evidence) | What was already known by each assessment date? | Reconcile the September quarter to annual and trailing figures. Explain the remaining nine months, bridge equity and distributions once, and isolate normalization effects. |
| [R3 · Accounting anchor](ACCEPTANCE.md#r3-01-accounting-anchor) | What does sustainable earnings power support without growth in residual earnings? | Show book, capital charge, residual earnings and anchor per share under explicit assumptions. Repeat without a quote. |
| [R4 · Implied growth](ACCEPTANCE.md#r4-01-implied-growth) | How much of the quote depends on future performance? | Show the signed gap, its share of price and implied residual earnings growth across required returns. Independently reproduce the quote or explain why the inversion fails. |
| [R5 · Funding and duration](ACCEPTANCE.md#r5-01-funding-and-duration) | What must management deliver, and for how long? | Translate each scenario into required returns, reinvestment and distributions. Bound the years of growth needed under an explicit continuation rule. |
| [R6 · Sustainability](ACCEPTANCE.md#r6-01-sustainability) | Has the business demonstrated the economics the price requires? | Deliver two dated reports. Compare historical performance with requirements, cite contrary evidence, explain changes and withhold unsupported conclusions. |

### Later work outside this sprint

- **R7 · Transfer to ten companies.** Start with five diverse issuers. Measure onboarding effort, historical evidence coverage, refusals and incremental refresh on the way to ten. Preserve the original ten-company proof and PG holdout conditions. Microsoft alone cannot establish transferability.
- **R8 · Optional forecast evaluation.** Compare simple one- or two-year baselines with alternatives using information available at each cutoff. Separate revisions and later outcomes. Require demonstrable out-of-sample improvement before adoption. Keep all providers optional.
- **Broader screening** follows validated transfer. Stage expansion to 50 and then larger dated universes with delistings, coverage limits and separate validation for distinct claim structures.

### How we measure progress

Start at [M15](docs/BENCHMARK.md#equivalent-annual-execution) with 18 development dates, eight annual common earnings observations and zero currently eligible intrinsic values. Original Microsoft figures remain frozen experiments. Publish safe aggregate evidence in the existing progress log. Count issuers as well as dates. Break out indicative, supported, matched-price, assisted, unassisted, withheld and failed results. Never count a rerun as another company. Track evidence coverage, first onboarding versus refresh time, manual interventions, material errors, forecast accuracy when outcomes mature and unexplained valuation changes. Mark unmeasured items unknown.

Keep the normalized reader optional. The equivalent workload retained 18 reconciliations and added 2,417,997 logical bytes. Revisit only for a demonstrable improvement. Additional engines, cloud delivery, Databricks, mobile clients and the semantic layer remain [future options](VISION.md).

## Earlier milestones and retained safeguards

The rows below preserve the original exit tests. They do not set execution order for the reset.

| Milestone | Investor or contributor outcome | Exit demonstration |
|---|---|---|
| M0 · Reliable history | A review survives restarts and cannot silently follow changed evidence | Resolve all four [independent findings](docs/reviews/e38018f/AFV-Independent-Review.md) and retain every existing behavior under test. Independent verification closes the checkpoint. |
| M1 · Financial evidence | Every selected figure explains its source, period, units, vintage and claim | Demonstrate a correction, quarterly and cumulative flows, and an unsupported claim through the same selection contract. |
| M2 · Reversible research | Explain how a second filing changes an earlier assessment | Reproduce both dates, reverse one choice and reconcile per-share differences, including any unallocated amount. |
| M3 · Provider interchange | A contributor can compare a second reader without changing the financial core | Demonstrate synthetic parity, then evaluate an actual inline filing independently. Keep adoption conditional on the evidence. |
| M4 · Multiple valuation methods | An investor can compare independent calculations and challenge assumptions | Reconcile matched residual earnings and cash flows. Explain one deliberate disagreement and preserve a valid forward result when inversion is unavailable. |
| M5 · Periodic watchlist | A local user can refresh only affected cases and see why the view changed | Rehearse no change, amendment, quote-only, missing quote and failed provider in an offline multi-issuer run. |
| M6 · Portable execution | The identical research example can run through a thin optional deployment adapter | Validate packaging offline. Keep actual Free Edition parity pending until an authorized run succeeds. |
| M7 · Contributor preview | A new contributor can install, reproduce and extend a worked example | Verify empty-directory installation, an extension guide and release evidence. Publication is a separate owner decision. |
| M8 · Real-company validation | Trace what changed between two filings for one operating company | [Issue #1](https://github.com/prashsub/AccountingForValuation/issues/1) · Reproduce both dated valuations, explain the difference and show when to withhold. |
| M9 · Ten-industry watchlist | Enter tickers once, compare dated assessments and inspect changes on desktop or phone | [#3](https://github.com/prashsub/AccountingForValuation/issues/3) · Run the [M9](ACCEPTANCE.md#m9-ten-industry-watchlist) panel with no issuer logic, verify [historical identity](ACCEPTANCE.md#m9-05-historical-identity) and [change attribution](ACCEPTANCE.md#m9-06-receipt-and-change-attribution), prove replay and show actionable reasons for missing results. |
| M9B · Real filing coverage | Process actual filings across different presentations and source historical closes independently | [#5](https://github.com/prashsub/AccountingForValuation/issues/5) · [Verify extraction, reconciliation and transfer](ACCEPTANCE.md#m9b-real-filing-coverage) to an issuer held out of mapping design. M9-04 retains the full panel proof. |
| M10 · Penman methodology audit | See exactly which principles the implementation supports and where it departs from the book | [#4](https://github.com/prashsub/AccountingForValuation/issues/4) · Trace all ten chapters of *Accounting for Value* to the pinned implementation, [metric definitions](ACCEPTANCE.md#financial-metric-definitions), original checks and prioritized findings under the [audit criteria](ACCEPTANCE.md#m10-penman-methodology-audit). |
| M11 · Intrinsic value and entry price | See what the common share is worth, whether the quote meets an explicit purchase rule and what would change the answer | [M11 checks](ACCEPTANCE.md#m11-intrinsic-value-and-entry-price) · Reproduce a two-date equity assessment, a withheld counterexample and separation from operating-model results. Use the existing [watchlist tracker](https://github.com/prashsub/AccountingForValuation/issues/3). |
| M12 · Challenge the valuation | Explain which business assumptions drive the gap between price and intrinsic value and when the conclusion changes | [Reproduce and challenge both dates](ACCEPTANCE.md#m12-methodology-challenge) without fitting forecasts to quotes. Retain unresolved disagreements for review. |
| M13 · Reuse standardized statements | Run diverse companies through one workflow and measure the work each additional company requires | [Compare actual provider output](ACCEPTANCE.md#m13-provider-reuse-and-coverage), validate the shared inputs, freeze the rules and use the original M9B and M9 tests for the ten-company proof. |
| M14 · Transfer beyond Microsoft | Measure what normalization saves and obtain a second two-date equity forecast | [Prove actual reuse and transfer](ACCEPTANCE.md#m14-transfer-beyond-microsoft), stress continuation assumptions and prepare the original replay for independent review. |
| M15 · Annual evidence and transfer | Verify complete filing history and connect annual controls to the existing equity engine | [Test on original evidence](ACCEPTANCE.md#m15-annual-evidence-and-transfer), measure like-for-like provider reuse and keep M14-03 open until an additional real pair qualifies. |
| M16 · Paused · Restore evidence and test transfer | Distinguish verified rights from missing history and advance the unsupported annual earnings cases | [Repair page and item handling](ACCEPTANCE.md#m16-restore-evidence-and-test-transfer), assess events independently and measure confirmed additional coverage. |

[Shared delivery](docs/ADR-004.md) remains optional and deferred. Keep local Python and the shared assessment contract independent of hosting, native clients and Databricks. No cloud deployment is a prerequisite for the research workflow.

For a research preview, require independently verified M0 repairs, a clean installation and a runnable evidence trail. Require M1–M5 and documented coverage before claiming broader scanner support. A completed audit can identify important gaps. Avoid claims of complete fidelity, exclusive capability, universal issuer support or deployment readiness without proof.

## Review archive

[Full research vision and architecture review at 4f686f0](docs/reviews/4f686f0/AFV-Research-Vision-and-Architecture-Review.md) · Historical copy including the original draft label, verification notes and recommendations. See the [later identity and attribution decisions](docs/ADR-006.md) for follow-up. Use the [vision](VISION.md) for long-term direction and the [backlog](BACKLOG.md) for current work.

[Full Penman and normalization review at 2f939df](docs/reviews/2f939df/AFV-Penman-Normalization-Review.md) · Full text with original pre-publication wording and normalized Markdown whitespace. Its calculations are independent controls. The [target architecture](ARCHITECTURE.md) and [ADR 008](docs/ADR-008.md) add the investor’s purchase criterion. Follow the [backlog](BACKLOG.md) for work and permissions in the current session for external actions.
