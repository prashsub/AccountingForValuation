# Delivery roadmap

Use the [backlog](BACKLOG.md) for live status and [acceptance criteria](ACCEPTANCE.md) for proof. The [research vision](VISION.md) describes future possibilities outside the queue. Milestones express outcomes. Independent tasks may proceed while a decision is pending. A milestone remains open until all its rows have evidence.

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

## Priorities

The first two priorities have dedicated milestones. The rest guide the choice of subsequent work. Preserve existing controls and local usability throughout.

1. **Generalize across issuers (M9 and M9B).** Address the [real evidence gaps](docs/BENCHMARK.md) first. Verify extraction independently of valuation and [compare existing normalizers](docs/REUSE.md#m9b-normalization-decision) before writing rules for unresolved fields. Demonstrate two dated assessments for each of ten companies across industries. Keep the same processing path and disclose unsupported cases.
2. **Check Penman fidelity (M10).** Independently of benchmark coverage, compare a pinned implementation with each chapter. Distinguish source principles, project conventions, approximations and defects before expanding valuation coverage.
3. **Strengthen accounting.** Address material findings first. Show how complex disclosures, restatements, financing and reversible judgments affect the common claim and prior assessments. Require independent review before changing financial defaults.
4. **Prove engine extensibility.** Have a contributor implement another method against the shared fundamentals and forecasts without changing ingestion, storage, reporting or deployment. Reconcile matched economics and explain genuine differences.
5. **Improve research usability.** Make it easy to trace an assessment to evidence, understand price-implied expectations, challenge an assumption and explain changes between filings.
6. **Prepare for open-source contributors.** Keep clean installation, free offline examples, executable extension guidance, documented limitations and reproducible release evidence. Preserve license and data permissions. Publication remains an owner decision.

[Shared delivery](docs/ADR-004.md) remains optional and deferred. Keep local Python and the shared assessment contract independent of hosting, native clients and Databricks. No cloud deployment is a prerequisite for the research workflow.

For a research preview, require independently verified M0 repairs, a clean installation and a runnable evidence trail. Require M1–M5 and documented coverage before claiming broader scanner support. A completed audit can identify important gaps. Avoid claims of complete fidelity, exclusive capability, universal issuer support or deployment readiness without proof.

## Review archive

[Full research vision and architecture review at 4f686f0](docs/reviews/4f686f0/AFV-Research-Vision-and-Architecture-Review.md) · Historical copy including the original draft label, verification notes and recommendations. See the [later identity and attribution decisions](docs/ADR-006.md) for follow-up. Use the [vision](VISION.md) for long-term direction and the [backlog](BACKLOG.md) for current work.
