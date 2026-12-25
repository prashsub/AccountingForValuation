# Roadmap implementation handoff

**Review branch** · `prashsub/AccountingForValuation` → `codex/penman-v2`. Compare with framework `c535ae7db87e8b54ee427b9242468d0fef742971`. Use `git log -1 --format=%H -- tests/test_contributor.py` to locate the M7-02 implementation checkpoint in this history. The [earlier handoff](HANDOFF.md) records pre-roadmap architecture and historical study limitations. Use [current interfaces](IMPLEMENTATION.md#incremental-roadmap-interfaces), [financial controls](METHODOLOGY.md), [decision records](ADR-003.md) and the [progress log](PROGRESS.md) for changes.

## R2.5 through R6 review

Use `git log -1 --format=%H -- valuation/sustainability.py` to locate the R6 checkpoint. Compare to `1c6ee54`. The [five tasks](../BACKLOG.md) use only existing captures. See the [method, private configuration and replay](GROWTH.md). Review `valuation/earnings_power.py` and `interim.py` first, then `anchor.py`, `required_growth.py`, `funding.py`, `sustainability.py`, `growth_changes.py` and the two growth rendering modules. The no-option R2 workflow retains its own studies and model. Its cache key includes all Python sources and therefore changes on a new implementation revision.

Review the cutoff-specific owner earnings proxy, unresolved earlier investment adjustment, dividend timing, level persistence, marginal return assumptions and the retrospective use of fixed normalization parameters. Growth in residual earnings is conditional. A favorable historical comparison cannot establish that future investment can earn the same returns. The same-company trial cannot establish transferability. Hold the strict gate and preserve the [three archive failures](TICKER.md#inherited-controls). M16 stays paused. No change to issues #3 or #5.

## R1 and R2 review

Review the changes since `ec3dd0e` in [single-ticker research](TICKER.md) and [the final checkpoint](PROGRESS.md#r2-03-attempt-1). R1 introduced the command and stress controls. R2 reconstructed original annual histories, froze the forecast before market matching and tested two historical comparisons. Inspect `annual_screen.py` for the boundary between affirmative evidence and incomplete legal history, `business.py` for share replacement and legacy persistence, and `expectations.py` for inverse repricing and the two reconciliations. All are inside `valuation/`. This is one assisted operating issuer, two provisional ranges, two compatible closes and zero strict admissions.

Follow [acceptance](../ACCEPTANCE.md#public-commands). Source and isolated wheel each passed 422 application cases including the 16 maintained boundary cases. Planner passed 25. The nine independent files passed 50 and failed the same [three inherited cases](TICKER.md#inherited-controls) in each installation. The provisional calculation makes no claim about a complete instrument history. M16 is paused, M11-08 remains with the reviewer and the holdout is untouched. The prior review below is historical.

## Reproduce and challenge

The Windows suite passed 410 application cases in source and again from an isolated wheel with no skips. The 18 planner tests, seven [archived review cases](reviews/a2b4d59/acceptance_cases.py), four [follow-up controls](reviews/1676988/acceptance_cases.py), four [annual review cases](reviews/7280434/acceptance_cases.py), six [earnings controls](reviews/f619c10/acceptance_cases.py), nine [precision and statement controls](reviews/95a5563/acceptance_cases.py), three [event and dividend controls](reviews/4c63284/acceptance_cases.py), eight [independent valuation controls](reviews/10310c9/acceptance_cases.py) and five [history and growth checks](reviews/a85733e/acceptance_cases.py) ran separately. The 16 earlier historical and boundary cases remain part of the application suite. No live valuation refresh or cloud test was performed. See [environment matrix](../CONTRIBUTING.md#environment-and-failure-reports).

See the [current eligibility change](BENCHMARK.md#filing-history-recheck) before using historical estimates. The three new history tests exercise boundaries, withdrawal, source identity, conflicts and the pre-opening amendment search. Three [annual evidence tests](../tests/test_annual_evidence.py) cover competing claims, outside profit and exhibit leads. Two [fiscal projection cases](../tests/test_forecast.py) check distributions and reject incomplete or conflicting paths. Two [annual provider tests](../tests/test_annual_provider.py) check signed outside profit, scope and permission withdrawal.

### M15 reviewer priorities

Recheck the [current class and filing windows](BENCHMARK.md#filing-history-recheck), [five exhibit leads](BENCHMARK.md#incorporated-evidence-still-needed) and [fiscal evidence boundary](BENCHMARK.md#fiscal-research-boundary). Keep M11-08 open pending independent review. The two earlier price comparisons can be reproduced only as frozen experiments. No current screen is supported. Review the [equivalent comparison](BENCHMARK.md#equivalent-annual-execution) before extending the provider adapter. The new route still performs a full ledger reconciliation.

### Review after 10310c9

Start with the [independent review](reviews/10310c9/README.md), [restricted replay results](BENCHMARK.md#restricted-replay) and [annual proof gaps](BENCHMARK.md#annual-anchor-attempts). Recheck [provider parity](BENCHMARK.md#normalized-statement-execution) on both dates and the [growth challenge](BENCHMARK.md#growth-challenge) with and without permitted prices. The eight application cases added after 392 cover blocker accounting, two provider safeguards, three annual controls and two growth checks. Keep the earlier historical checkpoints separate.

### Independent review after efd3c54

Reproduce the plan failure on efd3c54 and run all eight archives on the current branch. Compare the [event gate](BENCHMARK.md#material-event-validation) at 772693d, the [unpriced December pair](BENCHMARK.md#conditional-december-pair) at d578ce7 and the [paired purchase demonstration](BENCHMARK.md#paired-purchase-demonstration). Find the screen implementation with `git log -1 --format=%H -- valuation/entry_report.py`. Four tests cover forecasts and financing, three exercise purchase precision, attribution and revocation, and one challenges an altered dividend in a [frozen bridge](BENCHMARK.md#frozen-forecast-challenge). The [competition test](BENCHMARK.md#conditional-competition-grid) adds one bounded inverse regression. The [input ledger](INPUTS.md) adds a denominator check. The [provider trial](BENCHMARK.md#standardized-statement-trial) adds a selection and conflict control. Two further [historical controls](BENCHMARK.md#portable-earnings-trial) challenge parent and weighted roles. Two [development controls](BENCHMARK.md#development-transfer-results) protect the roster and installed help.

For [M11-08](../ACCEPTANCE.md#m11-08-independent-review), challenge award replacement, financing carry and deployment, the interim bridge, investment persistence, incremental returns and terminal fade. With authorized private access, remove the incorporated plan or final supplement on a copy. Restore it and reverse the later investment election. Recheck both independent distribution projections, quote suppression, the exact limit and one cent above the rounded-down maximum. Confirm TXN still fails the participating claim test and the separate lease control replays. PG remains sealed. Keep the experiment opt-in.

### Earlier review after 9d45e4d

Find the implementation with `git log -1 --format=%H -- valuation/forecast.py`. The fifteen additional maintained cases since 362 cover rates, class evidence, quarterly arithmetic, interim terms, award replacement and residual valuation. Reproduce the two original failures at 9d45e4d on a separate checkout. At this checkpoint run all five archives explicitly as listed in [acceptance](../ACCEPTANCE.md#m11-intrinsic-value-and-entry-price). Check [rate identity](BENCHMARK.md#rate-identity-and-precision), [common allocation](BENCHMARK.md#source-bound-common-attribution) and the [quarterly bridge](BENCHMARK.md#quarterly-common-evidence). The new primary route supersedes the earlier quarterly evidence gap for the two common flows and later adjustment. No later annual explanation was available for the earlier decision.

**Earlier review priority** · Challenge the [two annual common allocations](BENCHMARK.md#annual-common-allocation) and [conditional forecast](BENCHMARK.md#dated-forecast-trial). Review September holder entitlement, compensation credits, neutralizing share purchases, return on new capital and flat terminal residuals. The second December result depended on resolving offering and closing terms. Reproduce both installed outputs and suppress a rights source. Do not apply a new policy by default. M11-08 remains independent.

### Opt-in evidence review after 8c222db

Start with the [current panel](BENCHMARK.md#coverage-after-m11-diagnostics), [commands](BENCHMARK.md#conditional-common-earnings), [entry rule](ADR-008.md) and [progress](PROGRESS.md#m9b-12-attempt-1). Find the checkpoint with `git log -1 --format=%H -- valuation/operating_review.py`. Run `python tools/check_plan.py`, `python -m pytest -q tests`, `python -m pytest -q tools/test_check_plan.py` and the [explicit review commands](../ACCEPTANCE.md#m11-intrinsic-value-and-entry-price). The public tests do not contain private input files. The 40 additional application cases through 95a5563 include 24 purchase policy cases.

Review the [claim evidence](BENCHMARK.md#common-claim-evidence) before allowing the equity kernel to use any parent balance. Require [interim proof](BENCHMARK.md#interim-and-annual-earnings-quality) or an evidenced annual-to-date bridge. Review [cash and obligations](BENCHMARK.md#operating-review) separately. No reference or reverse result qualifies for the [entry policy](BENCHMARK.md#entry-policy-controls). The evaluator assumes validated model inputs. Its scenario adapter awaits the gated model. No new acquisition, default policy, holdout, release or deployment approval is implied.

### Review follow-up from `fd0e0d1` on 2026-12-23

The baseline passed 182 application tests. Five of seven additional cases failed. The repairs and optional reader work added 34 maintained cases. The initial M8 handoff added 18 cases and the accounting follow-up added another 18. All seven independent cases now pass. Find the final repair with `git log -1 --format=%H -- valuation/watchlist.py` on this checkpoint. See the [task evidence](PROGRESS.md#follow-up-to-fd0e0d1).

| Tasks and implementation | What to challenge |
|---|---|
| M1-06 `d36a09a` and M1-07 `f170251` | Vary caller precision and inject a one-dollar mismatch. Check share products, exact cumulative flows, UTC rollover, embargoes, genuine ties, local and frozen cutoffs. |
| M2-05 `585a931` | Try an E1 adjustment when earnings match across years. The narrow E2 example must reject it. Check undo and the original 50.870983 premium change. |
| M3-04 `d5ca2cc` and M3-02 `d4cc4a0` | [Reproduce the pair](PROVIDER-TRIAL.md) with permitted private inputs. Both optional readers matched the 12 scoped facts. The amendment has no effect on the inferred earlier quarter. No common-class conclusion follows. |
| M5-04 `4faf4b6` and M5-05 | Run `tests/test_watchlist.py` with the malformed issuer first and last. Rejected shares allow a first valid retry. A missing close cannot release an accepted binding. Preserve earlier batches as evidence. |

### Real-company follow-up from `a19c0e6`

See the [two-filing experiment](CASE.md) and [issue #1](https://github.com/prashsub/AccountingForValuation/issues/1). The first implementation is `279bf79`. Recreate both cases from inputs using the final build. The Costco comparison is retrospective, based on an explicitly reviewed common claim. Both dated closes were available and both methods matched. Review the operating lease treatment, lease interest proxy, cash assumption, gross recovery exclusion, distribution settlement and time attribution. Private inputs are required for this run. The Reading International case remains withheld. Use `tests/test_case.py` to reproduce the same calculation paths offline with invented data.

The [local candidate](RELEASE-CANDIDATE.md) resolved the setuptools package discovery warning for `valuation.examples`. The wheel includes both CSVs and the empty-directory demo passes.

After installing with the test extra, run from the checkout.

```powershell
python tools/check_plan.py
python tools/check_plan.py --next
python -m pytest -q tools/test_check_plan.py
python -m pytest -q -ra tests
python -I -m pytest -q -ra --import-mode=importlib tests
python -I -m pytest -q --tb=short docs/reviews/a2b4d59/acceptance_cases.py
python -I -m pytest -q docs/reviews/1676988/acceptance_cases.py
python -m pip check
python -I examples/adapter.py
valuation demo
valuation compare --offline --config examples/periodic.json --out private/comparison
afv_stage --input examples/periodic.json --output private/staged
```

Use a new directory for the demo if a previous run exists. For full isolation, build a fresh wheel, copy only tests and examples and run [acceptance](../ACCEPTANCE.md). The stage prints the same ID as the comparison. The outputs are private local files.

| Review range on this branch | Suggested independent reproduction |
|---|---|
| M0 through `c535ae7` | Credit fixes at `287373d`, test consolidation at `74e7324` and independent M0 clearance. Keep the archive immutable. |
| M1-01 to M1-04 · `c535ae7..21680e5` | Trace the two Q2 comparisons in `tests/test_snapshot.py`. A2 changes prior YTD from 40 to 45. Trailing income changes from 110 to 105. Frozen and earlier local evidence remain at 110. Verify share proof, calendars, local chronology and missing contexts. |
| M2-01 to M2-03 · `21680e5..957bff2` | Run the [two-date example](METHODOLOGY.md#two-date-research-example-m2-03). Check the 50.870983 premium change, counterfactual undo, and the signed interaction. Verify fallback and rollback on copies only. |
| M3-01 · `957bff2..e3fb60b` | Compare cutoff, unit and context handling with `tests/test_providers.py`. M3-02 initially lacked real evidence at `a9d07bd`. The follow-up above closes that gap. See [reuse](REUSE.md). |
| M4-01 to M4-03 · `a9d07bd..db963c4` | Independently verify 1750/11 before the common bridge. A one-point tail return change explains 1.053719 per diluted share. Review financing, tax, dilution and terminal alignment. |
| M5-01 and M5-02 · `db963c4..ef45554` | Review the second date for eight synthetic issuers. HOLD moves by 30 with unchanged forward value. The AMEND terminal difference and five withheld results remain visible. |
| M6-01 · `ef45554..332db06` | Check local [staged parity and failure handling](../examples/serverless/README.md). No actual workspace run, CLI validation or Delta adapter. |
| M7-01 and M7-02 · `332db06..a2b4d59` | Test the wheel from an empty directory, explicit CSV overrides and [contributor example](../examples/adapter.py). |

## Annual watchlist

After the pinned release candidate, M9-07 added nine [input recovery](WATCH.md#recover-a-rejected-command) cases. The [local watchlist](WATCH.md) supports permitted contextual inputs, offline reporting and pinned replay. See [pinned identity, receipt history and attribution](ADR-006.md). Read [the actual panel result](BENCHMARK.md) before evaluating coverage. The first run lacked evidence. [Independent quote and stage checks](BENCHMARK.md#coverage-by-stage) now cover two closes. The [bounded retry](BENCHMARK.md#bounded-retry-after-annual-review) captured 20 packages and selected 18 dates. Resume [M9B](../ACCEPTANCE.md#m9b-real-filing-coverage) with verified rights and reviewed treatment of outstanding distributions or participating claims before the holdout. Read the [completed chapter audit](PENMAN-AUDIT.md) and its [ranked findings](PENMAN-AUDIT.md#findings-for-independent-review) before changing financial assumptions.

## Decision queue

The [independent review](PROGRESS.md#independent-review-1676988) cleared M1-05, M2-04, M4-04 and M5-03 for the documented local scope. M3-03 keeps EdgarTools optional. The [accounting follow-up](CASE.md#lease-allocation-and-replay) verified the historic full deduction as a sensitivity. Exact interest allocation remains unresolved. See the [release checklist](RELEASE-CANDIDATE.md) and [live backlog](../BACKLOG.md). Deployment and publication remain owner decisions.

The examples are deliberately bounded. The existing SEC scanner has no new broad classification authority. The adapters require complete supplied evidence and explicit mappings. The new calculation paths are independently testable, with no automatic end-to-end conversion from a live filing to a reviewed classification. The two-date attribution and periodic comparison use different timing assumptions. The staged harness establishes local equivalence only. Older strict snapshots require their matching implementation. No stored data migration is required.

## Transfer review after 88d59d4

See the [frozen development run](BENCHMARK.md#frozen-development-run) and [operating prerequisites](BENCHMARK.md#operating-eligibility-after-the-freeze). On nine domestic operating issuers there were zero execution failures across 18 dates, four assisted dates (22.2%) and no unassisted forecasts. One dedicated common formula pair and one basic-section label pair passed unassisted. The participating pair stops at assisted history. One assisted pair reached a decision and five other pairs stopped at statement checks. Manual intervention counts and active time are unknown. Evidence for broader classes remains untested.

### Next unseen sample protocol

This is a proposed future validation protocol. It grants no collection permission. After the existing gates, pre-register a dated universe from an authorized historical listing snapshot, including inactive names. Exclude all issuers previously examined, affiliates and development controls. Freeze the available universe and evidence rights before parsing. Within each stratum sort by SHA-256 of the literal `AFV-transfer-1/` followed by the stable issuer identifier. Take the first five distinct issuers per group in the order below, assigning overlapping issuers to the first applicable group.

1. Delisted during the historical observation window, retaining missing closes or truncated histories.
2. Regulated banks and insurers.
3. Foreign reporters including IFRS and depositary receipts.
4. Multiple classes, convertible or participating claims.
5. Loss-making issuers at the earlier cutoff.
6. Other domestic operating issuers stratified by presentation, including noncalendar reporting and treasury shares.

Use the same two dates. Assign classes from information available at selection and isolate later delisting status from financial inputs. Publish counts of empty slots and restricted inputs. No substitutions for missing evidence, poor coverage, unsupported currency or economic ineligibility. Preserve the first uncured result before any assisted pass. Report coverage by stratum, stage and complete pair over the fixed 60 slots, failures per attempted date, interventions per attempt, reviewed dates, active total and median minutes, and all wrong acceptances. Check each accepted field against its original vintage and all accepted forecasts independently. Require zero unsupported acceptances, zero silent changes on replay and zero cross-issuer failures. For any class claimed transferable, require at least four of five unaided pairs reaching the claimed stage and independent verification of each. Report every exception. Require a new untouched sample after tuning. These are prospective research thresholds, separate from existing issue criteria.

### Extension boundaries

Supply another provider through the local `portable-1` contract and `statement_comparison.provider` with field definition, native sign, context, vintage, permissions and source IDs. Exercise the same controls and original evidence path. Do not add issuer routes or modify a forecast. A new method should consume reconciled observations and explicit judgments, return a price-independent result with its own eligibility and provenance, and add its comparison and rendering at the application boundary. No provider change is required. Today `earnings.research` still coordinates extraction, model choice and assessment. The selector and original filing checks share concepts. An independent vendor export and a plug-in method registry have not been demonstrated.
