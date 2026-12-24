# Delivery roadmap

Use the [backlog](BACKLOG.md) for live status and [acceptance criteria](ACCEPTANCE.md) for proof. Milestones express outcomes. Independent tasks may proceed while a decision is pending. A milestone remains open until all its rows have evidence.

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
| M9 · Ten-industry watchlist | Enter tickers once, compare dated assessments and inspect changes on desktop or phone | [#3](https://github.com/prashsub/AccountingForValuation/issues/3) · Run the [M9](ACCEPTANCE.md#m9-ten-industry-watchlist) panel with no issuer logic, prove replay and show actionable reasons for missing results. |

## Priorities

After the M8 accounting repairs, prioritize the local M9 watchlist. Keep new policies opt-in pending independent review. [Shared delivery](docs/ADR-004.md) is a separate design direction. M9 establishes its data contract. A hosted service, native clients and Databricks deployment are outside M9.

Protect historical trust first. Establish observation and judgment semantics before migrating stores. Prototype models on synthetic economic paths while optional provider access is pending. Use the first two-filing example as the product demonstration. Keep deployment outside the local release prerequisites.

For a research-preview recommendation, require independently verified M0 repairs, clean installation, clear coverage limits and a runnable evidence trail. For a broader scanner claim, require M1–M5 with the actual supported coverage documented. Avoid claims of exclusive market capability, full book fidelity, universal issuer coverage or deployment readiness without evidence.

Future work includes additional sectors, maintenance investment estimates, evidence-backed quality assessments, more valuation engines and broader data coverage. Add a task only when it has a concrete use case, owner, tests and a place in the dependency graph.
