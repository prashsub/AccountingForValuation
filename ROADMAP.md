# Delivery roadmap

Use the [backlog](BACKLOG.md) for live status and [acceptance criteria](ACCEPTANCE.md) for proof. The [research vision](VISION.md) describes future possibilities outside the queue. Milestones express outcomes. Independent tasks may proceed while a decision is pending. A milestone remains open until all its rows have evidence.

## Priorities

**One ticker, one useful report, then a repeatable refresh.** Start with an investor's short watchlist. Take permitted annual statements, estimate what one common share could be worth under explicit assumptions, compare a compatible market price and explain the difference. The [product decision](docs/ADR-011.md) separates an indicative research range from verified ownership and investment decisions. See [status](docs/STATUS.md) for current capabilities.

**Active work is limited to R1 and R2.** [M16](ACCEPTANCE.md#m16-restore-evidence-and-test-transfer) is paused in full. Its [known failures](docs/reviews/a3d1fcf/README.md) remain open. M11-08 and every existing review, owner and release decision retain their original standards. Windows Codex uses the [live queue](BACKLOG.md). R3–R6 describe direction only.

| Stage | Investor outcome | Evidence of progress |
|---|---|---|
| [R1 · One ticker](ACCEPTANCE.md#r1-01-one-ticker) | Evaluate one real operating company locally with one command. | An installed run produces a sourced indicative range, warnings and reusable HTML/JSON. Exercise an update, an ambiguous case and a refusal. |
| [R2 · Microsoft](ACCEPTANCE.md#r2-01-microsoft-evidence) | Understand the business assumptions behind two dated estimates. | Reconstruct the old path, produce a defensible independent range, show matched price comparisons where supported, challenge expectations and explain changes. Track missing comparisons explicitly. |
| R3 · Five companies | Onboard five real companies with different reporting and business models. | Store effective-dated profiles. Measure first-run effort versus refresh. Promote recurring exceptions only after independent transfer and rejection tests. |
| R4 · Ten companies | Run the same command on a diverse watchlist, then update only changed inputs. | Measure incremental coverage, unattended refresh and new code required. Preserve the original ten-company proof and first PG holdout until its prerequisites pass. |
| R5 · Historical validation | Understand when forecasts mislead. | Freeze inputs at each cutoff, measure subsequent earnings and return forecast errors against simple baselines, separate revisions, and test sensitivity and false acceptances. Market price is not ground truth for intrinsic value. |
| R6 · Broader screening | Expand first to 50, then toward the S&P 500 and Russell 2000. | Use permitted dated membership, delistings and representative cohorts. Report unsupported sectors and losses. Validate separate methods for financials and other distinct claims before coverage claims. |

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
