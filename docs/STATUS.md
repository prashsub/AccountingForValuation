# Implementation status

**December 30 index screen · experimental.** The [local SEC batch](INDEX-SCREEN.md#december-30-2026-workstation-run) processed 500 issuers. Of 348 positive basic earnings screens, 117 also supported a common book proxy. There were 349 usable five-year histories. The original annual run remains unpriced. A [separate private comparison](INDEX-MARKET.md#first-session) ranked ten of the 348 positive annual EPS cases, with two supported growth inversions at 10%. The [November settlement comparison](INDEX-SETTLEMENT.md#november-2026-workstation-run) reached 301 issuers on November 12 and 312 across the window. These indicative earnings comparisons add no growth results. The assisted results below use separate evidence and criteria.

This branch contains the 0.1.1.dev1 Python implementation. See the [local release candidate](RELEASE-CANDIDATE.md) for the exact build, checks and release limits. **Implemented** means a callable path exists. **Partial** identifies a narrower contract than the long-term objective. **Tested** refers to automated synthetic cases. **Experimental** marks an observed result with separately supplied inputs or a limited trial. **Planned** and **blocked** are outside the current runtime.

R1 and R2 add [local ticker research](TICKER.md). One assisted issuer produced two indicative ranges and two compatible historical comparisons. Zero new verified allocations or purchase decisions. The [review handoff](ROADMAP-HANDOFF.md) records 422 application and 25 planner passes, with 50 independent passes and three inherited failures. The original ledger below describes the M0 baseline. The [implementation notes](IMPLEMENTATION.md#incremental-roadmap-interfaces) and [progress entries](PROGRESS.md) track subsequent changes, including local staging and the installed demo.

**R2.5 through R6 · experimental.** Both [dated operating studies](GROWTH.md) ran from an installed wheel. The September update, three price-independent anchors per date, conditional growth, duration, funding and history are opt-in. Comparable three- and five-year tests passed. Neither date has ten-year support. See the [handoff](ROADMAP-HANDOFF.md#r25-through-r6-review) for verification and unresolved evidence.

**R9 extension · experimental.** [Price tiers and coverage](INVESTOR-REVIEW.md#settlement-comparison) add private CSV import, quote-driven rolling decisions, assisted award reserves and explicit scenario counts. Ten of twenty slots now have indicative anchors. Three have compatible comparisons, including one single-source standalone case. See [R9-02 verification](PROGRESS.md#r9-02-verified) and the [previous R9-13 run](PROGRESS.md#r9-13-verified).

**Original R9 · partial.** [Investor review](INVESTOR-REVIEW.md#two-date-results) adds a rights-checked bulk import, opt-in filing treatments, independent issuer clocks and historical tests inside the watchlist. Seven of 20 slots have indicative anchors. Two have compatible prices. The original run had no new comparison beyond the existing control. The subsequent R9-02 trial is recorded above. See the [evidence record](PROGRESS.md#r9-07-verified) for tests, shortfalls and replay.

**R8 · experimental refresh.** The [staged workflow](REFRESH.md) extends the same ten development companies to 20 dated parent balances and 20 trailing income observations. There are six indicative anchors and two corroborated comparisons. Setup is assisted. The results fall short of five anchors and five comparisons per cutoff. The refresh command is local and requires authorized inputs.

**R7 · assisted development watchlist.** The [coverage table and operating instructions](WATCHLIST.md) distinguish the two indicative issuers, one with matched prices, from the annual evidence rows. Company files and the local view are opt-in. Preserve R6, M13 and the original validation design. No strict admission or independent validation follows from this transfer.

## Real filing status

The following entries describe the earlier evidence trials. M15 withdrew current eligibility. Treat prior verification statements below as historical observations only.

The [development comparison](BENCHMARK.md#development-transfer-results) checks 18 of 20 dates. Eight have annual common earnings, including four derived without an issuer memo. Two frozen assisted forecasts reproduce. Both current screens are withheld after the [filing history recheck](BENCHMARK.md#filing-history-recheck). PG remains reserved.

See [the dated coverage matrix](BENCHMARK.md#paired-purchase-demonstration) for the assisted evidence trial. The earnings, materiality, quality, ownership, purchase and operating review modules are opt-in diagnostics. The UI can explain a refusal. Quarterly common earnings are verified at both historical cutoffs. Both annual common allocations are verified at filing precision. The [conditional forecast pair](BENCHMARK.md#conditional-december-pair) uses verified events and explicit assumptions. See `valuation/common_forecast.py`, `valuation/entry_report.py`, `tests/test_forecast.py` and `tests/test_purchase.py`. The two assisted comparisons exercise the [entry policy](ADR-008.md) with independently permitted inputs. M11-08 remains open. Neither the operating panel nor default financial policy changes.

## Capability ledger

All source paths below are relative to `valuation/` and test modules to `tests/`.

| Capability | Status | Source and verification | Remaining work |
|---|---|---|---|
| Annual equity residuals and distribution identity | Implemented, tested | `model.py` · `test_model.py`, `test_review.py` | Explicit reinvestment constraints beyond the forecast |
| Flat, growth and expiry continuation | Implemented, tested | `model.py`, `screen.py` · `test_review.py` | CLI grid only includes flat and expiry |
| Growth and required return inversions | Implemented, tested | `model.py`, `returns.py` · `test_model.py`, `test_extra.py`, `test_review.py` | Return solver is two-year only. Narrow spread and root limits apply. |
| Equity changes and operating/financing analysis | Implemented functions, partial issuer coverage | `accounting.py` · `test_accounting.py` | Real balance sheet classifications and consistent financing values |
| Direct SEC transport, extraction and lineage | Implemented for selected tags, tested and experimental | `edgar.py`, `sec.py` · `test_edgar.py`, `test_periods.py` | Recent submissions, no complete dimensional or custom taxonomy support |
| Accessions, amendments and dates | Partial, tested | `edgar.py`, `sec.py`, `sessions.py` · `test_edgar.py`, `test_session.py`, `test_periods.py` | Complete correction history, acceptance ordering within a day and post-2027 calendars |
| Interim normalization and annual reference | Partial, tested | `interim.py`, `sec.py` · `test_extra.py`, `test_periods.py`, `test_edgar.py` | Broader fiscal patterns, uncommon claims and disruption cases |
| Reviewed statements and conditional forecasts | Experimental, tested on synthetic data | `research.py` · `test_research.py` and private `tools/check_research.py` | Issuer-specific references, events and forecast assumptions need human validation |
| Quote validation and price-only refresh | Implemented, tested | `screen.py`, `history.py` · `test_scan.py`, `test_decisions.py` | US raw USD basis is user-declared. No automated split reconciliation. |
| Sector, evidence and abstention | Partial, tested | `decisions.py`, `sec.py`, `screen.py` · `test_decisions.py`, `test_bridge.py` | General SEC path cannot establish absent claims as zero. No bank method. |
| Synthetic ledger and stored replay | Implemented, tested | `decisions.py`, `review.py` · `test_decisions.py` | Source-specific chains, local writer and immediate predecessor verification |
| Historical adjustment paths and finite fade | Experimental, tested | `bridge.py`, `research.py` · `test_bridge.py`, `test_research.py` | Two rule families. Counterfactual undo differs from editing a general ledger. |
| Change explanations | Partial, tested | `attribution.py`, `bridge.py`, `history.py` · `test_decisions.py`, `test_bridge.py` | Mixed dates, methods and some source changes are unallocated |
| Persistence and report views | Implemented, tested | `cli.py`, `history.py`, `report.py`, `evidence.py` · `test_scan.py`, `test_review.py`, `test_decisions.py` | Separate snapshot formats, mutable latest pointers, no schema migration system |
| Alternate provider and reusable assessment boundaries | Planned | See [architecture](IMPLEMENTATION.md) and [reuse](REUSE.md) | Require a matched real filing trial and review of normalized contracts |
| Other engines, storage adapters and deployment | Planned for review only | No supported Python package path | No Databricks, Delta, Unity Catalog or scheduled execution |
| Permissive extraction or third-party redistribution | Blocked pending rights review | [License](../LICENSE) and [reuse boundaries](REUSE.md) | No licensing change on this branch |

## Evidence and history repair

The 96 original cases passed on the reviewed base. With the five independent cases added, the base wheel passed 97 and failed four. All four findings now have passing regressions in [test_afv_review.py](../tests/test_afv_review.py). The [boundary tests](../tests/test_evidence_history.py) exercise recovery and rejected input. See [ADR 001](ADR-001.md) for version selection, alias preflight, retries and remaining limits.

## Verification baseline

The previously reported 52 cases remain intact. `test_decisions.py` adds 37 cases and `test_bridge.py` adds seven. The independent review added five acceptance cases, including a seeded 1,000-path arithmetic control. Eleven more tests cover rollback, version ties, older data, amendment retries, pointer safety, failures and source binding. The resulting suite has **112 passed, zero skipped** on Windows with Python 3.12.16, DuckDB 2.0.1, tzdata 2026.6 and pytest 9.2.0. Ruff also passed on application, tests and tools. This is one tested environment. A supported version range is not a compatibility matrix.

The private checks separately reproduced both operating-company studies, kept the bank out of the model, and reconciled 48 comparison rows across four statements. No dataset is needed for the public suite. The handoff describes evidence limits, the independent calculation, unresolved dividend disclosure difference and review priorities.

Start with [HANDOFF.md](HANDOFF.md). See [milestones](SPRINT.md) for the earlier progression and [execution boundaries](AUTOMATION.md) for operational scope.

## Roadmap experiments

M1-01 through M1-04 add opt-in observations, three vintage modes, claim checks and an interim snapshot. Run `python -m pytest -q tests/test_observations.py tests/test_selection.py tests/test_claims.py tests/test_snapshot.py`. See [implementation](IMPLEMENTATION.md#incremental-roadmap-interfaces) and [methodology](METHODOLOGY.md#opt-in-interim-normalization-m1-04). Production classification and study defaults remain unchanged. M1-05 cleared this limited scope.

M2-01 through M2-03 cover typed judgments, sidecar verification and a public [two-date example](METHODOLOGY.md#two-date-research-example-m2-03). M3-01 supplies the offline provider comparison. M3-04 and M3-02 verified the [Reading International pair](PROVIDER-TRIAL.md) with two optional reader paths. M3-03 deferred runtime adoption. M4-01 through M4-03 separate the annual interfaces and add [operating methods](METHODOLOGY.md#unlevered-annual-experiment-m4-02). The [review follow-up](ROADMAP-HANDOFF.md) covers exact rolls, effective release dates, E2-only attribution, issuer isolation and accepted filing keys. The [independent review](PROGRESS.md#independent-review-1676988) records the five decisions and their limits. See [progress](PROGRESS.md) for exact tests and [backlog](../BACKLOG.md) for current dependencies.

M8-01 and M8-02 are an opt-in [two-filing operating experiment](CASE.md) in `valuation/case.py` and `valuation/case_change.py`. Thirty-six offline cases in `tests/test_case.py` complement the private Costco comparison. The experiment requires direct statement review, explicit mapping controls and a separate judgment for the follow-up. M8-03 and M8-04 check gross shares and weighted averages, then show [conditional lease sensitivities](CASE.md#lease-allocation-and-replay) where the split is unknown. No general stock-selection or updated investment call follows.

M9-01 through M9-03 implement the opt-in [annual workflow](WATCH.md) in `assessment.py`, `annual_feed.py`, `batch.py` and `watch_report.py`. See `test_assessment.py`, `test_batch.py` and `test_watch_cli.py`. M9-05 and M9-06 add [identity and versioned attribution](ADR-006.md), tested by `test_continuity.py` and `test_receipt.py`. M9-07 adds [watchlist recovery](WATCH.md#recover-a-rejected-command) in `cli.py` and `watch_report.py` with nine cases in `test_watch_cli.py` after the pinned local candidate. The [initial benchmark](BENCHMARK.md) had 0/20 priced dates. [M9B](../ACCEPTANCE.md#m9b-real-filing-coverage) addresses the missing evidence before the full retry. [Stage coverage](BENCHMARK.md#coverage-by-stage) separates two verified closes from zero priced assessments. [Annual adapter](BENCHMARK.md#annual-evidence-adapter) · experimental. All 20 annual packages captured. Eighteen dates passed context and selection checks. Four assisted statement and share bridges tied. No complete claim, forward or priced result. See `valuation/annual_adapter.py`, `valuation/context_evidence.py`, `tests/test_annual_adapter.py` and `tests/test_context_evidence.py`. The other two dates remain reserved. [Scope revalidation](BENCHMARK.md#reopening-staged-evidence), [four basic EPS roles](BENCHMARK.md#basic-earnings-and-ownership) and [dated obligation and lease diagnostics](BENCHMARK.md#obligations-and-lease-review) are implemented. Verified settlement, positive lease allocation and participating-claim valuation remain unsupported. The [M10 chapter audit](PENMAN-AUDIT.md) checks the pinned implementation independently of panel success and identifies missing classification and remeasurement controls.
