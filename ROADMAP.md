# Delivery roadmap

Use the [backlog](BACKLOG.md) for live status and [acceptance criteria](ACCEPTANCE.md) for proof. The [research vision](VISION.md) sets the investment question and the limits of forecasting. Milestones express outcomes. Independent tasks may proceed while a decision is pending. A milestone remains open until all its rows have evidence.

## Priorities

**Can I review my watchlist and see what changed, what the market expects and which businesses deserve further study?** Microsoft demonstrated the accounting-first approach at two dates. R7 tests the same workflow on other businesses and makes their results comparable in one report. Keep the [research boundary](docs/ADR-011.md) and [existing controls](docs/STATUS.md).

**Current scope is R7A through R7C. Skip R6.5.** Start with Costco. Keep the R6 economics as the reference. Change shared code for observed transfer problems or material errors, with regression evidence. Defer additional forecasting, funding matrices and issuer-specific research. Follow the [live queue](BACKLOG.md) and [R7 acceptance criteria](ACCEPTANCE.md#r7-watchlist-transfer). M16 remains paused. Preserve the M13 freeze, PG holdout, M11-08 and all review, owner and release gates.

| Stage | Investor outcome | Evidence of progress |
|---|---|---|
| [R1 · One ticker](ACCEPTANCE.md#r1-01-one-ticker) | Evaluate one real operating company locally with one command. | An installed run produces a sourced indicative range, warnings and reusable HTML/JSON. Exercise an update, an ambiguous case and a refusal. |
| [R2 · Microsoft](ACCEPTANCE.md#r2-01-microsoft-evidence) | Understand the business assumptions behind two dated estimates. | Reconstruct the old path, produce a defensible independent range, show matched price comparisons where supported, challenge expectations and explain changes. Track missing comparisons explicitly. |
| [R2.5 · Interim evidence](ACCEPTANCE.md#r2-04-interim-evidence) | What was already known by each assessment date? | Reconcile the September quarter to annual and trailing figures. Explain the remaining nine months, bridge equity and distributions once, and isolate normalization effects. |
| [R3 · Accounting anchor](ACCEPTANCE.md#r3-01-accounting-anchor) | What does sustainable earnings power support without growth in residual earnings? | Show book, capital charge, residual earnings and anchor per share under explicit assumptions. Repeat without a quote. |
| [R4 · Implied growth](ACCEPTANCE.md#r4-01-implied-growth) | How much of the quote depends on future performance? | Show the signed gap, its share of price and implied residual earnings growth across required returns. Independently reproduce the quote or explain why the inversion fails. |
| [R5 · Funding and duration](ACCEPTANCE.md#r5-01-funding-and-duration) | What must management deliver, and for how long? | Translate each scenario into required returns, reinvestment and distributions. Bound the years of growth needed under an explicit continuation rule. |
| [R6 · Sustainability](ACCEPTANCE.md#r6-01-sustainability) | Has the business demonstrated the economics the price requires? | Deliver two dated reports. Compare historical performance with requirements, cite contrary evidence, explain changes and withhold unsupported conclusions. |
| [R7A · Costco](ACCEPTANCE.md#r7-01-costco-baseline) | Add a second business without embedding its reporting conventions in the engine. | Run Costco first, save and replay its profile, trace measures to source facts and reproduce Microsoft unchanged. Demonstrate the new Costco anchor separately from its legacy controls. |
| [R7B · Five companies](ACCEPTANCE.md#r7-05-five-companies) | See which company knowledge transfers and what still needs review. | Evaluate COST, MSFT, TXN, CVX and CAT at two cutoffs each. Compare first attempts with refreshes. |
| [R7C · Ten-company watchlist](ACCEPTANCE.md#r7-06-ten-companies) | Review changes and unresolved questions in one local report. | Add UNP, CMG, JNJ, DHI and WM. Account for all 20 attempts, distinguish usable anchors from matched quotes and partial results, and prove one-command replay. |

### What carries forward

Every onboarding saves [company knowledge](ARCHITECTURE.md#company-profiles-and-refresh) and preserves [facts, dimensions and relationships](ARCHITECTURE.md#facts-dimensions-and-relationships) for a future semantic model and ontology. Use the existing evidence and calculations. R7 is a separate development exercise using Costco plus the nine available M13 development issuers. Preserve the original [ten-industry test](ACCEPTANCE.md#validation-panel) unchanged.

### Later work outside this sprint

- **R8 · Automated refresh.** Detect newly available permitted filings and quotes, process affected inputs and explain changes. Keep the local workflow free and scheduling opt-in.
- **R9 · Investor usability.** Simplify first-time ticker setup, watchlist management, drill-down and correction of missing inputs.
- **R10 · Fifty-company validation.** Measure useful coverage, errors, manual effort and cost on a broader dated sample before expanding further.
- **Later research.** Consider more valuation methods, semantic and ontology tooling and optional forecasting only when demonstrated investor needs justify them. Benchmark any forecasting change against simple point-in-time baselines.

### How we measure progress

Retain the historical [M15](docs/BENCHMARK.md#equivalent-annual-execution) baseline with 18 development dates, eight annual common earnings observations and zero currently eligible intrinsic values. Original Microsoft figures remain frozen experiments. Publish safe aggregate evidence in the existing progress log. Count issuers as well as dates. Break out indicative, supported, matched-price, assisted, unassisted, withheld and failed results. Never count a rerun as another company. Track evidence coverage, first onboarding versus refresh time, manual interventions, material errors, forecast accuracy when outcomes mature and unexplained valuation changes. Mark unmeasured items unknown.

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
