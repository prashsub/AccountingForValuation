# Implementation checkpoints

[Backlog](../BACKLOG.md) holds the current state. Append short, public, reproducible entries here. Keep the [original handoff](HANDOFF.md) as historical evidence. Do not paste raw research data, paths from personal machines or private logs.

## Starting point

The implementation at `e38018f` passed 96 public tests. Commit `d5e2b07` archived the [independent review](reviews/e38018f/AFV-Independent-Review.md) and [external tests](reviews/e38018f/README.md). At that baseline four additional checks failed and the Decimal control passed. The original demo expects a checkout with examples. These observations describe the baseline only.

## Entry format

Use a unique heading such as `## M1-01 attempt 1`. In the queue, link to the heading using the path `docs/PROGRESS.md` and its anchor `#m1-01-attempt-1`. Use plain ASCII letters, digits, spaces and hyphens in checkpoint headings.

- Record the task ID, date, outcome, author role and implementation SHA or uniquely named tests alongside a task-tagged commit.
- State what changed, the previous behavior, commands, observed pass/fail/skip counts, fixture type and any difference in economic output.
- Record compatibility, migration and rollback implications, unresolved risks and next eligible work. For blocked work give a concrete condition to resume.
- For review or owner gates record who made the decision, scope, exact revision, evidence and disposition. A request for review leaves the gate open.

## M0 repair review

**2026-12-23 · Independent reviewer · M0-01 through M0-06 cleared for the local research preview.** Reviewed [implementation 287373d](https://github.com/prashsub/AccountingForValuation/commit/287373df3ed0bd4d681bccfe749ed7bc72dccfa7) and [published revision 74e7324](https://github.com/prashsub/AccountingForValuation/commit/74e7324ed29cd4f145847a9ecd054462fdcb2af2). The maintained [five checks](../tests/test_afv_review.py) have the original review blob ID. [Eleven boundary cases](../tests/test_evidence_history.py) cover the repair decisions in [ADR 001](ADR-001.md).

| Task | Verified evidence |
|---|---|
| M0-01 | Selection sequence survives A → B → A, tied times and reopen. Failed inserts roll back. Old payloads keep unknown observation order. |
| M0-02 | Older configured dates cannot replace current assessment pointers or reports. Alias preflight and failed batch behavior pass. |
| M0-03 | An altered share basis under S2 is rejected. Equivalent inputs, withdrawal, reappearance, reversal and inspection of an older snapshot pass. |
| M0-04 | A normal refresh recovers the five delayed facts. Bounds and forced retry are covered for both annual and interim amendments. |
| M0-05 | One executable copy of the regressions. Rebuilt the wheel. Verified replay and the restored economic identity. |
| M0-06 | All four previously failing cases now pass independently. Proceed to observation contracts. No gate for release, deployment or wider method coverage is implied. |

On Linux with Python 3.12.16, `python -m pytest -q -ra tests` passed 112 cases from source. The 0.1.1.dev1 wheel passed the same 112 cases with `python -I -m pytest -q -ra --import-mode=importlib tests` outside the source tree with copied public examples and tests. Zero failures or skips. The two focused modules passed 16 cases, included in the 112. Ruff and pip check passed. Wheel contents were limited to the application and distribution metadata.

Ran the [public command sequence](HANDOFF.md) using fresh temporary outputs. The demo and earlier cutoff behaved as expected. The four flat values were 150 → 150 → 131.818182 → 150. Replaying the earlier exclusion retained the final current pointer. Compared HTML card identities, statuses and applicable reference values with JSON across the demo, earlier cutoff, current review and stored replay.

**Limits.** Single-writer behavior only. Database publication and filesystem reports still have separate failure boundaries. The old selection sequence cannot be recovered from first-seen timestamps. Preserve prior wheels and histories for exact replay and test migrations on disposable copies. Private studies and live infrastructure were outside this verification. Next work begins at M1-01.

## Windows roadmap verification

Implementation runs use the [acceptance commands](../ACCEPTANCE.md) with Python 3.12.16, pytest 9.2.0, DuckDB 2.0.1, tzdata 2026.6 and Ruff 0.17.8. Each full gate runs the planner and its 12 tests, Ruff, source tests, pip check, builds with local dependencies using `python -m pip wheel . --no-deps --no-build-isolation`, checks wheel members, installs in a fresh environment and runs the isolated suite and 16 evidence cases outside the checkout. Demo, earlier cutoff, four-step review, replay, HTML/JSON reasons, closing books, residuals and both inverse repricings use the public fixtures. Counts below exclude repeated runs. The first source baseline at c535ae7 passed 112 application and 12 planner cases. M0 credit stays with the verified repair and independent clearance.

## M1-01 attempt 1

2026-12-23 · Implementation · done. `test_direct_observations` and `test_context_scale_and_absence` failed before the adapter and passed after it. Five synthetic facts retain accession, order and availability. A scaled 1.2 and 1200 match economically, distinct contexts remain traceable and missing differs from zero. Full gate passed 114 source and 114 installed, no failures or skips. Defaults and storage unchanged.  Next · M1-02.

## M1-02 attempt 1

2026-12-23 · Implementation · done. `test_three_vintages`, `test_selection_audit` and `test_journal_reversion` passed after the missing selection interface was added. At February 10 public evidence gives 12, locally observed evidence gives 11 and the frozen ID gives 10. The February 5 cutoff excludes both subsequent corrections. Unknown history, conflicting facts and missing IDs withhold results. No scanner default changed. Full gate passed 117 source and 117 installed, no failures or skips.  Next · M1-03.

## M1-03 attempt 1

2026-12-23 · Implementation · done. `test_consolidated_claim_and_split`, `test_prior_zero_is_not_current_proof`, `test_claim_mismatch` and `test_missing_minority_and_unproven_class` cover nine cases after a missing-module failure. Common 190 divided by 95 ending shares gives 2. Missing or inconsistent proof withholds the result. Full gate passed 126 source and 126 installed, no failures or skips.  Next · M1-04.

## M1-04 attempt 1

2026-12-23 · Implementation · done. `test_normalized_flows`, `test_withheld_snapshot` and `test_correction_frozen_snapshot` passed after the missing interface failure. Q1–Q3 and 52/53-week examples reconcile. A2 changes prior cumulative income 40 to 45 and trailing 110 to 105. Local and frozen selections preserve 110. A broken roll, incompatible comparative or bank withholds results. Review dates and periods in `tests/test_snapshot.py` from base c535ae7. No default or database change. Full gate passed 139 source and 139 installed, no failures or skips.  Next · M2-01 independently, M1-05 awaits reviewer.

## M2-01 attempt 1

2026-12-23 · Implementation · done. `test_synthetic_event_reversal`, `test_mixed_tax_and_effect_identity` and `test_historical_event_path` passed after a missing module failure. The historical example takes EPS from 16 to 15.1 and back. A pre-tax reduction of 2500 at 20% on 1000 shares gives a reduction of 2 once. Missing share basis and duplicate effects fail. Existing reports unchanged. Full gate passed 142 source and 142 installed, no failures or skips.  Next · M2-02.

## M2-02 attempt 1

2026-12-23 · Implementation · done. `test_legacy_migration_rollback`, `test_inspect_previous_code`, `test_file_store_manifest` and `test_legacy_unhashed_labels_need_strict_replay` passed after a missing interface failure. A separate v1 manifest supports repeat export and rollback with the original database byte-identical. Strict replay reproduced both synthetic paths. Unsupported schemas, changed rows or code cannot silently pass strict replay. Full gate passed 146 source and 146 installed, no failures or skips.  Next · M2-03.

## M2-03 attempt 1

2026-12-23 · Implementation · done. `test_reconstruct_both_dates`, `test_signed_ordered_changes` and `test_future_amendment_and_recorded_event` passed after the missing interface failure. The [worked command](METHODOLOGY.md#two-date-research-example-m2-03) gives 150.392198 then 129.521215. Undo gives 137.850554. Ordered premium change 50.870983 includes interaction 0.469134 once. Reordering dates leaves the change unallocated. See base 21680e5 for independent M2 review. Full gate passed 149 source and 149 installed, no failures or skips.  Next · M3-01, independent M1 and M2 decisions outstanding.

## M3-01 attempt 1

2026-12-23 · Implementation · done. `test_provider_contract` passed after a missing interface failure. The SEC-shaped cache and fixture independently give 215 through May 1 and 220 on May 2, matching economic IDs and differing provenance. EUR, a segment, unknown consolidated dimensions and an extension cannot replace USD totals. No live access or new dependency. Full gate passed 150 source and 150 installed, no failures or skips.  Next · M3-02.

## M3-02 attempt 1

2026-12-23 · Implementation · blocked. Isolated EdgarTools 6.7.0 (MIT) reproduced 138 and 185 Assets tuples and two synthetic contexts after redirecting its cache to a temporary directory. [Trial details](REUSE.md#m3-02--offline-follow-up). No permitted real inline filing pair with dimensions is staged. Resume with the original and amended filing bundles plus reviewed context evidence. No adoption or live requests. Public controls at e3fb60b passed 150 source and installed, 12 planner. Documentation only here.  Next · M4-01.

## M4-01 attempt 1

2026-12-23 · Implementation · done. `test_quote_and_policy_are_separate` and `test_cli_reuses_grid_when_cushion_changes` passed after import failure. Quote 125 to 155 changes inversion while forward stays 150. At price 90 the cushion change from 20% to 10% changes classification without a new grid. Failed inversion preserves forward output. Existing decision and study gates unchanged. Full gate passed 152 source and 152 installed, no failures or skips.  Next · M4-02.

## M4-02 attempt 1

2026-12-23 · Implementation · done. `test_separate_terminals`, `test_flat_cash_and_residual` and `test_unsupported_economic_path` passed after the missing interface failure. Fraction arithmetic before implementation gave 1750/11. Separate cash and operating residual calculations both returned 159.090909 within 1e-10. Closing capital 122.4 bridges terminal 183.6 to premium 61.2. Full gate passed 160 source and 160 installed, no failures or skips.  Next · M4-03.

## M4-03 attempt 1

2026-12-23 · Implementation · done. `test_common_bridge`, `test_tail_diagnostic`, `test_tax_is_an_operating_flow` and `test_wrong_basis` passed after missing module failure. Equal claims give 10.674242 diluted. Raising the FCFF terminal return by 1 point explains +1.053719 a share, within 1e-10 of the independent control. Unsupported claims fail, missing return retains operating residuals. Base a9d07bd for independent M4 review. Full gate passed 170 source and 170 installed, no failures or skips.  Next · M5-01, M4-04 remains dependent on M2 review.

## M5-01 attempt 1

2026-12-23 · Implementation · done. `test_incremental_refresh`, `test_quote_threshold_and_stale_ids` and `test_cutoff_and_provider` passed after missing import. Only two grids rebuilt in the eight-issuer case. A quote updates inversion, a cushion reuses both calculations and a failed provider withholds its issuer. A repeated batch is identical. No live refresh. Full gate passed 173 source and 173 installed, no failures or skips.  Next · M5-02.

## M5-02 attempt 1

2026-12-23 · Implementation · done. `test_periodic_outputs` and `test_escape_and_cutoff` caught missing implementation and a tuple/list mismatch. Standardized flow lists and retained exact equality. The installed [compare command](../README.md#two-date-comparison) produced two dates for eight issuers, three complete and five withheld on the second date. HOLD price +30, value unchanged. Identifiers, thresholds, grid and reasons verified. Review from db963c4. Full gate passed 175 source and 175 installed, no failures or skips.  Next · M6-01, M5 review dependencies remain open.

## M6-01 attempt 1

2026-12-23 · Implementation · done. `test_bundle_parameters`, `test_staged_parity` and `test_interrupted_publication` passed after missing import. The installed wheel entry point twice matched the full local comparison, including IDs and abstentions. Interrupted publication recovered, conflicting completed output was rejected. Offline structure checks only. No Databricks CLI validation, remote execution or resource use. Full gate passed 178 source and 178 installed, no failures or skips.  Next · M7-01, M6-02 stays open for the owner.

## M7-01 attempt 1

2026-12-23 · Implementation · done. `test_demo_from_empty_directory` and `test_demo_overrides` both failed before packaging and now pass. Installed demo in a separate empty directory returned 150. Inspected all 40 wheel members. Only two data files, matching original invented DEMO, PAR and BANK inputs from 66547a4. GPL file unchanged. Installed staged parity passed twice. Full gate passed 180 source and 180 installed, no failures or skips.  Next · M7-02.

## M7-02 attempt 1

2026-12-23 · Implementation · done. `test_example_reader` and `test_adapter_command` first lacked the sample. Exact console comparison then caught scientific notation. The installed example now prints missing on February 4 and selects consolidated 1200 USD on February 5. Empty demo, 40 wheel entries and two installed local parity runs passed. See [handoff](ROADMAP-HANDOFF.md) for review ranges and limitations. Full gate passed 182 source and 182 installed, no failures or skips.  Next · no eligible automatic task. M1-05 needs independent review and M3-02 needs real inline evidence.

## Independent review a2b4d59

2026-12-23 · Independent reviewer · changes requested for M1-05 at `a2b4d599446cdc0a3a5e0e80d1f6ab2e62ebec00`. The 22 completed tasks retain their implementation credit. [Review and acceptance cases](reviews/a2b4d59/README.md) record two accounting and availability findings plus three downstream failures. No downstream review gate was advanced.

Ran `python -m pytest -q -ra tests tools/test_check_plan.py` with 194 passes and the clean installed application suite with 182 passes. The explicit reviewer file produced five failures and two passing controls. The wheel demo, local comparison parity and original operating valuation controls passed. Recheck against the published repair SHA. Next automatic task is M1-06. The [SEC pair plan](reviews/a2b4d59/provider-trial.md) supplies source links and expected amounts for an isolated provider trial. Real parsing remains pending.

## Follow-up to fd0e0d1

2026-12-23 · Integrated the independent review by fast-forward from a2b4d59. Baseline `python tools/check_plan.py` selected M1-06. `python -m pytest -q tests tools/test_check_plan.py` gave 194 passes (182 application and 12 planner). `python -I -m pytest -q --tb=short docs/reviews/a2b4d59/acceptance_cases.py` with the reviewed wheel gave five failures and two controls passing. Subsequent entries use the Windows full gate above plus that explicit archive command with each fresh wheel. Each archived failure is identified below. The archive is excluded from the maintained count.

| Finding | Archived case |
|---|---|
| M1-06 | `test_exact_roll_rejects_one_dollar_under_low_caller_precision` |
| M1-07 | `test_same_effective_date_rule_for_filter_and_priority` |
| M2-05 | `test_year_one_exclusion_never_changes_year_two_in_flat_case` |
| M5-04 | `test_invalid_quote_metadata_cannot_abort_other_issuer` |
| M5-05 | `test_rejected_share_count_does_not_bind_first_valid_filing` |

No store migration or new financial default. Preserve old wheels for strict replay. Use a separate history when comparing builds.

## M1-06 attempt 1

2026-12-23 · Implementation · done. `test_exact_scaled_reconciliation` and `test_unsupported_magnitudes_fail_before_formatting` reproduced rounding or trap failures. Fixed a double-scaled test input without changing the expected 110000001. Across precisions 3, 8, 28 and 64 a one-dollar break now withholds results, exact cumulative and share rolls pass, and caller flags are unchanged. Archive 3 passed, 4 failed (M1-07, M2-05, M5-04, M5-05). Full gate passed 187 source and 187 installed, no failures or skips.  Next · M1-07.

## M1-07 attempt 1

2026-12-23 · Implementation · done. `test_public_priority_uses_effective_day` failed both same-day and UTC rollover cases before repair. Original 100 is eligible on February 3 and corrected 90 on February 4. UTC day rollover delays it to February 5. Embargo, tied conflicting filings, arrival order, local and frozen queries pass. Archive 4 passed, 3 failed (M2-05, M5-04, M5-05). Full gate passed 190 source and 190 installed, no failures or skips.  Next · M2-05, M1-05 remains open to independent review.

## M2-05 attempt 1

2026-12-23 · Implementation · done. `test_two_date_year_boundary` and `test_mixed_year_undo_and_supersession` failed before the field guard. The narrow E2 example rejects E1, mixed fields and false reversals, including the equal-earnings case that previously lost 8.329339 per share. The original premium change remains 50.870983. Archive 5 passed, 2 failed (M5-04, M5-05). Full gate passed 193 source and 193 installed, no failures or skips.  Next · M3-04.

## M3-04 attempt 1

2026-12-23 · Implementation · done. `test_pair_lineage_and_vintages` and `test_pair_rejection` passed 11 synthetic cases after the missing interface failure. A real index used nested label markup, now covered. The [trial](PROVIDER-TRIAL.md) verified 16 private files, distinct bundles, 12 scoped facts, original, filing-day, revised, frozen and local selections. No claim assumed. This resolves the input blocker in [attempt 1](#m3-02-attempt-1) and reopens M3-02. Archive 5 passed, 2 failed (M5-04, M5-05). Full gate passed 204 source and 204 installed, no failures or skips.  Next · M3-02.

## M3-02 attempt 2

2026-12-23 · Implementation · done. test_optional_reader_requires_both_views_and_exact_context first lacked the example, then passed alongside the eleven harness controls. Isolated EdgarTools 6.7.0 inline and instance views both matched all 12 real scoped facts and shared-selector dates, frozen and local views. See [checks and limitations](PROVIDER-TRIAL.md). No change to production providers or financial outputs. Archive 5 passed, 2 failed (M5-04 and M5-05). Full gate passed 205 source and 205 installed, no failures or skips.  Next · M5-04. M3-03 remains independent.

## M5-04 attempt 1

2026-12-23 · Implementation · done. `test_quote_failure_is_local_and_bounded` reproduced AttributeError in both orders. Invalid metadata, dates, close types and overflow now withhold only the affected issuer. Healthy row equals a standalone run. Six focused checks passed. Archive 6 passed, 1 failed (M5-05). Full gate passed 207 source and 207 installed, no failures or skips.  Next · M5-05.

## M5-05 attempt 1

2026-12-23 · Implementation · done. `test_first_valid_filing_after_rejection` exposed five premature bindings. Corrected inputs now match a fresh batch. `test_valid_filing_bound_before_downstream_failure` protects accepted inputs without a close or usable forecast. Fourteen watchlist tests passed. Archive 7 passed, zero failures. See [review handoff](ROADMAP-HANDOFF.md). Full gate passed 216 source and 216 installed, no failures or skips.  Next · no eligible automatic work. Independent M1-05 and M3-03 decisions pending.

## M8-01 attempt 1

2026-12-23 · Implementation · done. Integrated a19c0e6 before publishing M5-05 at 4ed2591. Its clean wheel passed 216 cases and all seven archived checks. [Issue #1](https://github.com/prashsub/AccountingForValuation/issues/1) · `test_freeze_annual_case` and `test_case_abstains` cover selection, rejection, repricing and replay. [Private run and commands](CASE.md) for COST 0000909832-26-000093 on 2026-10-08 passed 10 statement checks, both rolls, independent Decimal and financing controls. The fresh wheel matched the two methods within one cent and replayed the frozen result. Archive 7 passed. Full gate passed 226 source and 226 installed, no failures or skips.  Next · M8-02.

## M8-02 attempt 1

2026-12-23 · Implementation · done. [Issue #1](https://github.com/prashsub/AccountingForValuation/issues/1) · `test_frozen_pair_and_reversal`, `test_reject_unsafe_followup` and `test_exclusion_provenance_and_private_precision` cover both vintages, chronology, comparison, ledger and isolated arithmetic. [Private reproduction](CASE.md) used COST 0000909832-26-000093 on 2026-10-08 and 0000909832-26-000185 on 2026-12-17. The installed run passed 10 and 11 statement comparisons, equity and share rolls, both methods within a cent, independent Decimal and implied-price checks, HTML/JSON checks, reversal, restoration and both replays. Zero unexplained ordered difference. Reading International still withheld. Archive 7 passed. Issue closure reserved for the reviewer after remote verification. Full gate passed 234 source and 234 installed, no failures or skips.  Next · independent M1-05 and M3-03. No eligible automatic tasks.

## Independent review 1676988

**2026-12-23 · Independent reviewer · [1676988e9c5b5447b005a62fe3e6feba65fcaf74](https://github.com/prashsub/AccountingForValuation/tree/1676988e9c5b5447b005a62fe3e6feba65fcaf74)**

Linux verification from the repository root passed `python -m pytest -q -ra tests tools/test_check_plan.py` (246), Ruff and pip check. A rebuilt wheel passed `python -I -m pytest -q -ra --import-mode=importlib tests` (234 outside the checkout), the previous seven independent checks and the empty-directory demo. Setuptools warned about discovery of `valuation.examples` despite the working packaged demo. Verify package contents again during M7-03. The decisions below cover only the stated local research scope. No financial defaults change.

- **M1-05 cleared.** The repaired selector used one effective date for filtering and priority. UTC rollover, reversed input order, receipt time and frozen ID passed. The amended Q2 case changed trailing income from 110 to 105 while frozen evidence retained 110. Quarterly income was 26, common book 190 and ending shares 95. Sixteen deliberately inconsistent amounts across four caller precisions were withheld. Preserve explicit claim evidence and the narrow fiscal calendar. The separate M8 importer has its own validation path.
- **M3-03 decided.** Defer runtime adoption. Keep the direct reader and the optional isolated EdgarTools experiment. The [pair comparison](PROVIDER-TRIAL.md) used two concepts and the same selection policy. I cross-checked the [original](https://www.sec.gov/Archives/edgar/data/716634/000071663424000025/rdi-20240630x10q.htm) and [amended](https://www.sec.gov/Archives/edgar/data/716634/000071663425000004/rdi-20240630x10qa.htm) public statements. Liabilities increased by $3.465 million. The same loss correction affected Q2 and YTD, leaving Q1 unchanged. Withholding common value is appropriate. Private extraction outputs were unavailable. No added dependency, data redistribution, license change or upstream action.
- **M2-04 cleared.** Independently reconstructed the two-date premium change of 50.870983. The standalone interaction of 0.469134 is already in the ordered path. Editing the later filing preserved the earlier result and invalidated the pinned later decision. An E1 adjustment can no longer silently change E2. The order describes counterfactuals, not causation.
- **M4-04 cleared for matched scenarios.** In 500 seeded paths of one to six years, both engines matched independently discounted cash flows after the claim bridge to within $0.000000001 per diluted share. All 500 one-point terminal-return changes matched their separate discounted effects. Each forecast still needs evidence and explicit tax, financing, discount and continuation assumptions. No approval for generalized issuer classification.
- **M5-03 cleared for local, staged watchlists.** Eight issuers per date, five withheld on the second date. HOLD changed by 30 in price with zero reference movement. The two malformed-input regressions passed. All assessment IDs appeared in HTML, and staged and comparison JSON were identical. Keep periodic use supervised. No live data service, schedule, Databricks parity or general real-issuer screening was demonstrated.

**M8 follow-up.** [Issue #1](https://github.com/prashsub/AccountingForValuation/issues/1) is closed. I reproduced the public two-date reversal and frozen replay, and checked the public filing inputs below. I did not have the private configurations, historical quotes, reports or original receipts needed to independently reproduce the private values. [Issue #2](https://github.com/prashsub/AccountingForValuation/issues/2) tracks two additional controls before the release checklist.

Run `python -I -m pytest -q docs/reviews/1676988/acceptance_cases.py` explicitly. At the reviewed revision two controls passed and two new adverse cases failed. [The independent file](reviews/1676988/acceptance_cases.py) is outside default collection. Add maintained tests for the repairs and preserve the historical record.

## M8-03 attempt 1

2026-12-23 · Implementation · done. Fast-forwarded to f975026. [Issue #2](https://github.com/prashsub/AccountingForValuation/issues/2) · `python -I -m pytest -q docs/reviews/1676988/acceptance_cases.py` went from two failures and two passes to four passes. Earlier archive seven passed. Six new synthetic regressions including `test_weighted_inversion_despite_rounded_eps`, `test_gross_share_evidence_even_if_net_roll_ties` and `test_ending_shares_can_exceed_weighted_counts` first failed and now pass. Invalid evidence withheld. Valid period-end issuance no longer causes a false failure. Original Costco files preserved and both cases replayed on 1676988. No migration. Full gate passed 240 source and 240 installed, no failures or skips.  Next · M8-04.

## M8-04 attempt 1

2026-12-23 · Implementation · done. [Issue #2](https://github.com/prashsub/AccountingForValuation/issues/2) · Eleven failing synthetic split and override cases now pass, plus `test_revert_and_restore_lease_allocation_on_both_dates`. [Commands and primary evidence](CASE.md#lease-allocation-and-replay) · COST 2026-10-08 and 2026-12-17, original configs, new directory. No support for an exact split. Both endpoints reconciled at all rates and passed separate Decimal, implied-price, attribution, reversal, HTML and frozen checks. Full deductions reproduced the original points exactly. Original wheel replayed both dates and 16 preserved files retained identical hashes. Independent archives 7 and 4 passed. [Rollback](ADR-005.md). Full gate passed 252 source and 252 installed, no failures or skips.  Next after integrating 52f8882 · M9-01.

## M9-01 attempt 1

2026-12-23 · Implementation · done. Integrated 52f8882 and preserved its ADR 004. M8-04 published at f85a22c and issue #2 closed. [Issue #3](https://github.com/prashsub/AccountingForValuation/issues/3) · `test_view_contract` and `test_price_permissions_and_pinned_history` initially lacked an interface. All five synthetic cases now verify CLI, Python, JSON, HTML, restricted fields, price-only reuse and immutable replay. Independent archives 7 and 4 passed. Existing stores untouched. Full gate passed 257 source and 257 installed, no failures or skips.  Next · M9-02.

## M9-02 attempt 1

2026-12-23 · Implementation · done. `test_stage_reuse_retry_and_immutable_history` and `test_permutation_rename_and_unseen` cover 10 invented symbols plus an unseen identity. The initial binding and future-period controls failed before correction. Fifteen maintained batch cases now pass including amendment, split, alias, tax, lease, missing evidence, undo and isolated retry. No real coverage inferred. Independent archives 7 and 4 passed. Full gate passed 272 source and 272 installed, no failures or skips.  Next · M9-03.

## M9-03 attempt 1

2026-12-23 · Implementation · done. test_watch_command_and_parity, test_annual_demo_accessibility_and_replay and test_missing_input_recovery first failed on missing interface. test_decision_undo_and_later_input exposed a mislabeled reversal. Fresh wheel from an empty Windows directory verified two priced first runs, selection-only reuse, one amendment, isolated failure, retained prior, recovery and CLI replay. Offline Chrome at 1344 and 375 px passed keyboard, focus, filter, sort, native expansion and page width checks without page errors or external requests. See [scope](WATCH.md#run-inspect-and-retry). Planner 12 and separate archived controls 7 + 4 passed. Full gate passed 275 source and 275 installed, no failures or skips.  Next · M9-04.

## M9-04 input preflight

2026-12-23 · Implementation · preflight. [Panel evidence and resumption](BENCHMARK.md) on installed 4390ce1. Matched 20 public filing references. Missing local contextual source exports and matching permitted session closes. Zero of ten pairs, zero of twenty dated values. Two claim and eighteen unavailable results re-read. Both private controls and ten independent synthetic pairs passed. No code changes. Keep #3 open. M10 waits for the benchmark.  Reviewer 686c2bc added prerequisites during preflight. Repeat after M9-05 and M9-06. Next · M9-05.

## M9-05 attempt 1

2026-12-23 · Implementation · done. Integrated 686c2bc. On the M9-02 wheel test_cross_issuer_direct and test_relabel_same_filing reproduced unrelated history and a withheld rename. Eleven continuity tests now cover both boundaries, conflicting evidence, permissions, basis and old replay. Planner 12 and archived 7 + 4 passed. Full gate passed 286 source and 286 installed, no failures or skips.  Next · M9-06.

## M9-06 attempt 1

2026-12-23 · Implementation · done. Four initial failures included receipt loss of a judgment and a spurious assumption change. test_known_at_and_duplicate_receipts also caught a false conflict. test_mixed_change_bridge and test_legacy_view_copy_and_code_only verify attribution, old reads and rollback on a copy. Fresh wheel, empty-directory demo, CLI retry, replay and offline Chrome at 1344 and 375 px passed again. Planner 12, archives 7 + 4 passed. Full gate passed 290 source and 290 installed, no failures or skips.  Next · M9-04.

## M9-04 attempt 1

2026-12-23 · Implementation · blocked. Reran [the unchanged panel](BENCHMARK.md) with installed 7c41de8 following M9-05 and M9-06. All 20 withheld views replayed, zero qualified pairs. Need verified contextual claim and amendment evidence plus dated raw permitted closes. Synthetic Decimal checks across 60 scenarios, ten first-date CLI replays, ten second-date cache hits, Costco and Reading controls passed again. Code unchanged. #3 stays open, #4 awaits completion.  Next · M7-03.

## M7-03 package preparation

2026-12-23 · Active. Reproduced the setuptools 84.2.1 discovery warning under verbose offline wheel build. Explicitly listed the examples namespace and the two original CSVs. Rebuilt without warnings. Four demo-resource and contributor cases passed, including test_demo_from_empty_directory. Next verify this exact packaging commit from a clean clone before the local checklist.

## M7-03 attempt 1

2026-12-23 · Implementation · done. [Local checklist](RELEASE-CANDIDATE.md) · f0d2fc6567c817d9e1340dc644806134537e8bc6 verified on codex/penman-v2. Offline clean clone, 48 inspected members, dependency and isolated import checks, empty-directory demo, contributor adapter, original and annual replay, two local staging comparisons, CLI recovery and offline Chrome widths 1344 and 375 passed. Planner 12, archived 7 + 4 passed. Rechecked private controls and panel results. Owner gates remain open. No release or cloud validation. Full gate passed 290 source and 290 installed, no failures or skips.  Next · no eligible automatic work until M9-04 evidence arrives or another handoff is queued.

## M9-07 attempt 1

2026-12-23 · Implementation · done. Follow-up to M9-03 under [#3](https://github.com/prashsub/AccountingForValuation/issues/3). At ad0a892 the installed f0d2fc6 package returned a priced comparison despite missing --prices, --decisions or --config files. Nine failing cases now pass, including test_unused_watch_input_cannot_replace_report. All three rejected calls left all 12 existing files unchanged. Offline Chrome at 1344 and 375 px verified visible recovery, coverage, keyboard and layout. Planner 12 and archived 7 + 4 passed. Rechecked M8 repairs 51693a7 and f85a22c, both Costco dates and 16 preserved files, Reading withholding and ten synthetic pairs. The [panel](BENCHMARK.md) repeated 18 unavailable and two claim refusals. All 20 views replayed. Zero priced pairs. Keep #3 open. Full gate passed 299 source and 299 installed, no failures or skips.  Next · M9-04 remains blocked until contextual filings and matched session closes are available.

## M9B-01 attempt 1

2026-12-23 · Implementation · blocked. Fast-forwarded a52396d. [Acquisition record](BENCHMARK.md#m9b-acquisition-and-independent-checks) · test_fixed_panel_and_public_reference, test_missing_package_no_network and test_no_anonymous_online_access. Verified unchanged offline reread of both real Reading bundles and the annual selection manifest. MSFT needs both inline packages, nine more need submissions and packages. SEC identification unset and alternate sites denied access. Resume on permitted evidence. PG reserved. Planner 17, archives 7 + 4 passed. Full gate passed 302 source and 302 installed, no failures or skips.  Next · M9B-02.

## M9B-02 attempt 1

2026-12-23 · Implementation · blocked. [Real inventory](PROVIDER-TRIAL.md#m9b-numeric-inventory) · test_inline_and_instance_qname_equivalence follows an actual unprefixed XML share-unit parsing failure. Reading yielded 1134 and 1248 matched occurrences with seven conflicts per filing, distinct class axes and original restatement checks intact. No valuation inference. Need two annual panel issuers with inline, instance, human statement ties and class evidence. Planner 17 and archives 7 + 4 passed. Full gate passed 304 source and 304 installed, no failures or skips.  Next · M9B-03.

## M9B-03 attempt 1

2026-12-23 · Implementation · done. [Private market verification and sources](BENCHMARK.md#independent-close-acquisition) · attempted all twenty, corroborated MSFT on both sessions and repeated bulk import with identical IDs. Checked exact date and claim joins. Rejected missing corroboration, adjusted basis, incompatible claim, receipt timing, substituted day and conflicting observed closes. test_joint_filers_are_not_independent_quotes guards against repeated accessions. Eighteen dates remain uncovered. Planner 17 and archives 7 + 4 passed. Full gate passed 306 source and 306 installed, no failures or skips.  Next · M9B-05.

## M9B-05 attempt 1

2026-12-23 · Implementation · done. [Stage results](BENCHMARK.md#coverage-by-stage) · test_baseline_unavailable_and_unresolved_claim checks the original counts. Two installed runs on the actual panel retained all 20 views and generated identical coverage IDs. Two accession selections, two corroborated closes, zero priced comparisons. Panel extraction unattempted for lack of packages. Planner 17 and archives 7 + 4 passed. Full gate passed 307 source and 307 installed, no failures or skips.  Next · M10-01 while M9B-01 and M9B-02 await permitted packages.

## M10-01 attempt 1

2026-12-23 · Implementation · done. [Audit](PENMAN-AUDIT.md) pinned 2b7501a and CUP edition. Examined chapters 1–3. Installed checks 38 + 39 passed including test_bridge, test_chapter3 and test_return. Recomputed both Costco equity rolls and endpoints, verified replay and MSFT withheld twice. No real equity forecast validation.  Next · M10-02.

## M10-02 attempt 1

2026-12-23 · Implementation · done. Chapters 4–7 examined against 2b7501a. Installed operating and view checks 27 passed including test_operating and test_tail_diagnostic. Independent two-date NOPAT trace through both engines, 12 per-share cells and central continuing values matched. No growth-risk calibration.  Next · M10-03.

## M10-03 attempt 1

2026-12-23 · Implementation · done. Chapters 8–10 examined against 2b7501a. Installed decision, receipt, coverage and watch checks 54 passed including test_mixed_change_bridge and test_unavailable_comparisons_visible_before_expansion. Checked IDs, reasons, recovery and missing comparisons for all 20 actual views. Confirmed both private reversals and recorded missing remeasurement control.  Next · M10-04.

## M10-04 attempt 1

2026-12-23 · Implementation · done. [Final audit](PENMAN-AUDIT.md) against 2b7501a. Ten chapter checks, 26 metric IDs, NOPAT traced to both methods. Review priorities include ten unmapped requirements or conditional fields. All 45 package files match baseline. Planner 17, explicit subset 16, archives 7 + 4, lint, dependency checks, offline demo, cutoff, reversal, replay, repricing and staged equivalence passed. Findings require review. No financial policy changes. Full gate passed 307 source and 307 installed, no failures or skips.  Next · resume M9B-01 and M9B-02 when permitted filing packages or access are available.

## M9B-01 attempt 2

2026-12-23 · Implementation · done. Fast-forwarded ef388fc. [Bounded capture](BENCHMARK.md#bounded-panel-capture) succeeded for all 20 annuals, 161 verified receipts and two identical offline reads. Source baseline 307 passed, installed bundle, inventory and coverage checks 6 passed including test_fixed_panel_and_public_reference. Prior attempt retained.  Next · M9B-02.

## M9B-02 attempt 2

2026-12-23 · Implementation · done. [Real annual ties](PROVIDER-TRIAL.md#annual-presentation-checks) · 20 face comparisons, four zero balance residuals, changed treasury component axis, 31 occurrences quarantined. Installed inventory and filing pair suites 14 passed including test_inline_and_instance_qname_equivalence. Prior Reading controls retained.  Next · M9B-07.

## M9B-07 attempt 1

2026-12-23 · Implementation · done. [Inventory replay](BENCHMARK.md#verified-inventory-coverage) · reproduced the absent context path. test_amended_context_requires_eligible_sequence and test_absent_inventory_and_replaced_manifest pass. Reading 2/2 contexts and 0 common claims. Panel 4/20 contexts, two identical replays. Fixed source-only example lookup exposed by outside-tree installation. Planner 17 and archives 7 + 4 passed. Full gate passed 309 source and 309 installed, no failures or skips.  Next · M9B-08.

## M9B-08 attempt 1

2026-12-23 · Implementation · done. [Field comparison](BENCHMARK.md#normalization-comparison) · four vintages, ten fields, 20 direct statement ties, four equity and four share rolls. EdgarTools generic reverse index and xbrl-normalize confirmed control totals. XUSSS version and rights limits recorded. Inventory and claim checks 11 passed. No new mappings or holdout use.  Next · M9B-04.

## M9B-04 attempt 1

2026-12-23 · Implementation · blocked. [Annual evidence adapter](BENCHMARK.md#annual-evidence-adapter) · test_attribution_rejects_incomplete_or_mixed_vintages and test_real_disclosure_blockers_survive_review passed. All 20 captured, 18 contexts and selections, four assisted count and equity ties, zero panel forward or priced. Two identical watch runs. Reading base and amendment verified. Outside-panel Costco 12 quote-free method checks. Planner 17, subset 16, archives 7 + 4 passed. Outstanding distributions, unallocated lease interest and participating earnings require evidence or independent review. PG reserved. Full gate passed 314 source and 314 installed, no failures or skips.  Next · resume M9B-04 after independently reviewed treatment and the missing claim, financing and lease evidence for a first eligible pair.

## Independent annual review 7280434

2026-12-23 · [Review and controls](reviews/7280434/README.md) at [7280434](https://github.com/prashsub/AccountingForValuation/commit/7280434c36da6ba414ca4a67a0bb00f84062a4e4). Source and planner 331 passed, earlier archives 11 passed. New explicit archive one passed and three failed. Confirmed common EPS evidence, a changed prior-year dividend comparison and two historical participating allocations. Lease component producers are missing and positive distributions remain excluded. Private panel not rerun. M9B-09 through M9B-11 precede a bounded M9B-04 retry. No gate cleared or financial default changed.

## M9B-09 attempt 1

2026-12-23 · Implementation · done. Integrated bae9ce1. Reproduced 1 pass and 3 failures on the unchanged 7280434 source. [Reopened evidence](BENCHMARK.md#reopening-staged-evidence) · test_incomplete_scope_review_is_not_a_claim and test_all_required_fields_have_individual_recovery pass. Rejected 112 real document variants, preserved all original refusals and replayed 18 selected views. Planner 17, subset 16, archives 7 + 4 + 4 passed. Full gate passed 317 source and 317 installed, no failures or skips.  Next · M9B-10.

## M9B-10 attempt 1

2026-12-23 · Implementation · done. [Basic roles](BENCHMARK.md#basic-earnings-and-ownership) · test_common_role_requires_basic_reference_and_separate_denominator passed. Four numerators anchored, two exact participating bridges, 20 invalid note variants rejected. Ten consolidated, six parent balance and eight profit attribution ties. Missing competing-claim evidence and the single-class limit remain. Planner 17, subset 16, archives 7 + 4 + 4 passed. Full gate passed 319 source and 319 installed, no failures or skips.  Next · M9B-11.

## M9B-11 attempt 1

2026-12-23 · Implementation · done. [Distribution vintages and lease controls](BENCHMARK.md#obligations-and-lease-review) · test_comparative_observation_has_distinct_release_and_digest passed. Two orders, first cutoff, later comparison and removal verified. Both quarter controls tied to local exports. Second deductions and unsupported lease substitutions rejected. Original Costco replay, reversals and 12 quote-free controls passed. No positive allocation or verified settlement. Planner 17, subset 16, archives 7 + 4 + 4 passed. Full gate passed 322 source and 322 installed, no failures or skips.  Next · one bounded M9B-04 retry.

## M9B-04 attempt 2

2026-12-23 · Implementation · blocked. [Bounded retry](BENCHMARK.md#bounded-retry-after-annual-review) at 290e8a5. All 48 package modules matched the clean build. Replayed 20 views. Context and selection 18/20, four EPS traces, two closes, no complete claim or eligible pair. All 18 quote-free checks retained the same blockers. No holdout access. No more retries without evidence or review. Planner 17, subset 16, archives 7 + 4 + 4 passed. Full gate passed 322 source and 322 installed, no failures or skips.  Next · independent review of competing claims, distribution obligations and lease classification before reopening M9B-04.

## Independent financial review f619c10

2026-12-23 · [Review](reviews/f619c10/README.md) of [f619c10](https://github.com/prashsub/AccountingForValuation/commit/f619c1041be44819c5a34a80ce0bdc09cdd4979d). Accepted M9B-09 through M9B-11 in scope. Application 322, planner 17, earlier archives 15 and new arithmetic cases 6 passed. Private panel and wheel not rerun here. [ADR 007](ADR-007.md) records two independent opt-in research calculations. M9B-04 remains blocked. No new full valuation, permission, contact use or holdout inspection.

## M11 planning handoff

2026-12-23 · [Archived the full normalization review](reviews/2f939df/AFV-Penman-Normalization-Review.md) at the [reviewed baseline](https://github.com/prashsub/AccountingForValuation/commit/2f939df6a2413568ded422d1af647fa64bd779a7), retaining the original wording and normalizing whitespace only. Added [M11 acceptance](../ACCEPTANCE.md#m11-intrinsic-value-and-entry-price) and the [intrinsic value and entry policy](ADR-008.md). No runtime change. All 65 previous rows preserved. Planner simulations confirmed the normal order and continued independent work with evidence gaps. Application 322, planner 17 and archived cases 21 passed. The 16 boundary checks passed on a separate rerun. Private panel and wheel not rerun. Next · M9B-12, then follow the planner.

## M9B-12 attempt 1

2026-12-23 · Implementation · done. Integrated 8c222db. [Earnings evidence](BENCHMARK.md#conditional-common-earnings) · test_reported_annual_denominators passed. Verified four EPS roles, two assisted references, 18 mutations, quote removal, replay and Chrome at 1344 and 375 px. No operating promotion. Planner 17, subset 16, archives 7 + 4 + 4 + 6 passed. Full gate passed 327 source and 327 installed, no failures or skips.  Next · M9B-13.

## M9B-13 attempt 1

2026-12-23 · Implementation · done. [Required earnings](BENCHMARK.md#reverse-earnings-evidence) · test_market_requires_both_permissions passed. Verified both sessions, six exact repricings, 20 mutations, unchanged forward results without quotes, permission loss and failed restricted replay. Offline Chrome matched 20 rows at 1344 and 375 px. Planner 17, subset 16, archives 7 + 4 + 4 + 6 passed. Full gate passed 332 source and 332 installed, no failures or skips.  Next · M11-01.

## M11-01 attempt 1

2026-12-23 · Implementation · done. [Dictionary trial](BENCHMARK.md#five-mapping-candidates) · reproduced on unchanged 6a4deeb source and installed wheel. Fourteen original occurrences, ten existing signals, no new selections or dependencies. Direction, claim and later comparative controls passed. Planner 17, subset 16, archives 7 + 4 + 4 + 6 passed. Full gate passed 332 source and 332 installed, no failures or skips.  Next · M11-02.

## M11-02 attempt 1

2026-12-24 · Implementation · done. [Uncertainty](BENCHMARK.md#output-specific-uncertainty) · test_exposure_overlap_and_unbounded_entitlement passed. Verified dated signed differences, conditional location ranges, reversal, refusal and replay. Offline Chrome matched at 1344 and 375 px. Planner 17, subset 16, archives 7 + 4 + 4 + 6 passed. Full gate passed 334 source and 334 installed, no failures or skips.  Next · M11-03.

## M11-03 attempt 1

2026-12-24 · Implementation · blocked. [Interim controls](BENCHMARK.md#interim-and-annual-earnings-quality) · test_signed_annual_adjustment_reversal. Two trailing parent totals, one annual stress and reversal. Earlier cutoff and permission removal, installed replay and both browser widths verified. Missing both quarterly allocation roles and signed investment disclosures. Planner 17, subset 16, archives 7 + 4 + 4 + 6 passed. Full gate passed 336 source and 336 installed, no failures or skips.  Next · M11-04. Resume the interim command with local primary Q1 roles and signed after-tax columns.

## M11-04 attempt 1

2026-12-24 · Implementation · blocked. [Common claim evidence](BENCHMARK.md#common-claim-evidence) · test_parent_components_cannot_substitute_for_claim. Four parent ties, four gross rolls and rights removal refusals, two actual participation allocations, replay and desktop/mobile verified. No eligible common book. Planner 17, subset 16, archives 7 + 4 + 4 + 6 passed. Full gate passed 337 source and 337 installed, no failures or skips.  Next · M11-06 independently. Obtain affirmative senior, temporary, participation, conversion and minority reconciliation before resuming common valuation.

## M11-06 attempt 1

2026-12-24 · Implementation · blocked. [Entry policy controls](BENCHMARK.md#entry-policy-controls) · test_exact_policy_boundary and 23 related controls. Twenty real refusals. Zero and missing margin, quote removal, replay, desktop and mobile verified. Missing dated forecasts. Planner 17, subset 16, archives 7 + 4 + 4 + 6 passed. Full gate passed 361 source and 361 installed, no failures or skips.  Next · M11-07 independently. Resume screen integration with two M11-05 results and matched permissions.

## M11-07 attempt 1

2026-12-24 · Implementation · done. [Operating review](BENCHMARK.md#operating-review) · test_restricted_is_subset_not_addition. Both income ties, restriction-axis removal, cash-only conservation, duplicate refusals and withheld values verified. Replayed Costco including 12 price-free calculations and 16 preserved file checks. Exact private replay and expanded Chrome views at 1344 and 375 px passed. [Coverage](BENCHMARK.md#coverage-after-m11-diagnostics) unchanged for the full gate. Planner 17, subset 16, archives 7 + 4 + 4 + 6 passed. Full gate passed 362 source and 362 installed, no failures or skips.  Next · No eligible automatic work. Independent examination of claim priority and interim evidence before model work, operating classification review separately. Keep issues #3 and #5 open.

## Review 95a5563

2026-12-24 · Independent review · [Findings and public controls](reviews/95a5563/README.md) · [Opt-in claim method](ADR-009.md). Reviewed 95a5563b596ae70ba58e74bb721404a73fd87184. Public checks passed 362 application, 17 planner and 21 prior archive cases. Of nine new independent cases seven passed and two exposed caller-dependent rate normalization and replay. Repair under M11-09. Resume M11-04 and M11-03 separately using existing permitted evidence. M11-06 integration waits for M11-05. No valuation, evidence waiver, new acquisition or M11-08 sign-off. Private execution remains implementation-reported.

## M11 quarterly authorization

2026-12-24 · Owner authorization recorded for Windows Codex. [Bounded intake](../ACCEPTANCE.md#m11-quarterly-acquisition) covers only the two September Microsoft 10-Q packages needed for M11. Count retries and resumptions against one 30-request budget. No acquisition was performed in this handoff. No task or review gate was closed. Keep the existing planner order and continue independent work if access fails.

## M11-09 attempt 1

2026-12-24 · Implementation · done. [Rate replay](BENCHMARK.md#rate-identity-and-precision) · test_long_rates_remain_distinct_during_replay. Fast-forwarded to 9d45e4d, reproduced two failures and 28 passes. Both repaired. Private legacy amounts, stored identities under changed caller settings, HTML and Chrome at both widths verified. Planner 17, subset 16, archives 7 + 4 + 4 + 6 + 9 passed. Full gate passed 368 source and 368 installed, no failures or skips.  Next · M11-04 and shared authorized quarterly intake.

## M11-04 attempt 2

2026-12-24 · Implementation · blocked. [Reported attribution](BENCHMARK.md#source-bound-common-attribution) · test_incorporated_description_rejects_obsolete_security_reference. Verified MSFT movement, security and incorporation controls, altered accessions, TXN refusal, installed replay and two browser widths. No affirmative pair. Both referenced instruments are missing from permitted local holdings. Current priority and redeemable terms remain unresolved for opening and closing balances. Shared intake captured only the two quarterly primaries in two attempts. Planner 17, subset 16, archives 7 + 4 + 4 + 6 + 9 passed. Full gate passed 369 source and 369 installed, no failures or skips.  Next · M11-03. Resume M11-04 with the actual incorporated charter and description, amendments and pinned per-date review via --claims.

## M11-03 attempt 2

2026-12-24 · Implementation · done. [Quarterly evidence](BENCHMARK.md#quarterly-common-evidence) · test_current_comparative_sign_and_reversal. Two verified primary documents in two aggregate requests. Common flows 104,912m and 142,631m USD, September parent rolls 363,076m and 470,509m. Signed change −8,256m, sensitivity 134,375m and undo confirmed. Missing, duplicated, shifted, conflicting and future evidence rejected. Unpriced source matched installed priced quarterly IDs. CLI replay and expanded HTML/JSON matched at 1344 and 375 px. Preserved 16 Costco files, both replays and 12 forward controls. Planner 17, subset 16, archives 7 + 4 + 4 + 6 + 9 passed. Full gate passed 370 source and 370 installed, no failures or skips.  Next · No eligible automatic work. Source the incorporated instruments for M11-04 before M11-05 or M11-06. Keep original operating and review gates.

## M11-04 attempt 3

2026-12-24 · Implementation · done. [Annual common allocation](BENCHMARK.md#annual-common-allocation) · test_ownership_review_requires_matching_period_and_security passed. Both annual rolls and 16 private refusals verified. TXN withheld. Exact installed replay and offline Chrome 1344/375 passed. Planner 17, subset 16, archives 7 + 4 + 4 + 6 + 9 passed. Full gate passed 371 source and 371 installed, no failures or skips.  Next · M11-05.

## M11-05 attempt 1

2026-12-24 · Implementation · blocked. [Dated forecast trial](BENCHMARK.md#dated-forecast-trial) · test_economic_increment_replacement_and_terminal_distribution and test_intervening_offering_blocks_roll_to_december passed. One assisted cutoff and one September-only anchor. No paired claim. Reproduced and fixed Windows CLI encoding. Exact installed replay, offline browser 1344/375, unchanged unpriced identities, private policy boundary, permission loss and Costco preservation verified. Planner 17, subset 16, archives 7 + 4 + 4 + 6 + 9 passed. Full gate passed 377 source and 377 installed, no failures or skips.  Next · obtain permitted terms for the October and November 2026 securities events and validate ownership, financing and timing before rerunning M11-05. M11-06 awaits the pair.

## Review 4c63284

2026-12-24 · Independent review · [Evidence, findings and source links](reviews/4c63284/README.md). Checked 4c6328461a8279931d6b35247a47a86ace07651f. Public application 377, planner 17 and prior archives 30 passed. Two new direct dividend checks passed. One new 2025 award event refusal failed. Repair offline in M11-10, then re-evaluate M11-05 with the documented evidence requirements. The earlier quarterly authorization ended. The owner provided a separate extension below. M11-06 still requires a pair. M11-08 remains open. No independent private replay or policy approval.

## M11 event authorization

2026-12-24 · The owner authorized [one bounded Windows intake](../ACCEPTANCE.md#m11-event-acquisition). Five 2026 Microsoft events and necessary SEC exhibits plus the December 2025 plan approval and its October proxy. Four prior requests count against the original 30. At most 26 remain in aggregate. No Windows capture or private contact use by the reviewer. No financial defaults, trading or deployment authorized.

## M11-10 attempt 1

2026-12-24 · Implementation · done. [Material event validation](BENCHMARK.md#material-event-validation) · test_plan_approval_requires_more_than_event_codes_and_nonempty_text failed before and passed after. Twelve private refusals, arithmetic comparisons, historical and installed replay, 1344/375 Chrome and source suppression passed. Prior results remain experimental. Planner 17, subset 16, archives 7 + 4 + 4 + 6 + 9 + 3 passed. Full gate passed 377 source and 377 installed, no failures or skips.  Next · M11-05.

## M11-05 attempt 2

2026-12-24 · Implementation · done. [Conditional December pair](BENCHMARK.md#conditional-december-pair) · test_separate_replacement_fades_and_freezes_the_unit_count and test_net_proceeds_match_debt_not_common passed. One assisted forecast pair, exact unpriced source and wheel equality, identical paths with prices, 26 negative event checks, independent geometric distributions, TXN refusal, unpriced replay and 1344/375 Chrome. No operating change. Planner 17, subset 16, archives 7 + 4 + 4 + 6 + 9 + 3 passed. Full gate passed 381 source and 381 installed, no failures or skips.  Next · M11-06.

## M11-06 attempt 2

2026-12-24 · Implementation · done. [Paired purchase demonstration](BENCHMARK.md#paired-purchase-demonstration) · test_tradable_limit_uses_exact_floor_even_when_caller_rounds and test_reprice_verified_rows_without_inheriting_a_revoked_comparison passed. Two dated forecasts, two compatible comparisons and two opt-in screens. Both exact boundaries, adjacent perturbations, access loss, investment reversal and restoration, unpriced identities, installed CLI replay and 1344/375 Chrome matched. TXN withheld, original Costco preserved and PG sealed. Planner 17, subset 16, archives 7 + 4 + 4 + 6 + 9 + 3 passed. Full gate passed 384 source and 384 installed, no failures or skips.  Next · M11-08 independent review. No remaining eligible automatic work. Keep M9B-04 blocked pending new evidence satisfying the original gates.

## M12 and M13 handoff

2026-12-24 · Reviewer planning on top of d578ce71410eea58ec35d5045f5d09b7f1f61744. Preserve the new two-date forecast checkpoint and complete the Microsoft screen first. The [new tasks](../BACKLOG.md) start after M11-06. [M12](../ACCEPTANCE.md#m12-methodology-challenge) challenges the valuation and [M13](../ACCEPTANCE.md#m13-provider-reuse-and-coverage) compares complete statement inputs and measures transfer. [ADR 010](ADR-010.md) records reuse boundaries. All 18 planner tests passed, including a rehearsal against the live queue with pending review, blocked provider work and a sealed holdout. This handoff changes no financial code, results, data rights or approval status. No new acquisition. The original operating, holdout and ten-pair proofs remain required.

## Screen and reviewer integration

2026-12-24 · Preserved both same-branch tips a1dfb45 and 452ae82. The reviewer queue supersedes the earlier empty planner result. Combined gates passed 384 source, 384 installed, 18 planner and 33 archived cases. All 64 installed modules matched the screen build. The installed pair reproduced identical private HTML and JSON. Next · M12-01 after verifying publication, then continue in planner order. M11-08 remains independent.

## M12-01 attempt 1

2026-12-24 · Implementation · done. [Frozen forecast challenge](BENCHMARK.md#frozen-forecast-challenge) · test_dated_parts_reconcile_and_reject_a_changed_dividend passed. Recovered both frozen forecasts with and without price evidence, six direct payment ties, three reconciled changes, quote-only rollback, earlier-after-later restore, CLI replay and 1344/375 offline Chrome. Planner 18, subset 16, archives 7 + 4 + 4 + 6 + 9 + 3 passed. Full gate passed 385 source and 385 installed, no failures or skips.  Next · M12-02 using the declared alternatives, then M13. Preserve M11-08.

## M12-02 attempt 1

2026-12-24 · Implementation · done. [Conditional competition grid](BENCHMARK.md#conditional-competition-grid) · test_implied_persistence_requires_a_bounded_identifiable_premium passed. 108 matched scenarios, six forward inversion controls, frozen source and wheel grid equality, unchanged original forecasts, access suppression, exact CLI replay and Chrome 1344/375. R&D and independent operating methods remain unsupported. Planner 18, subset 16, archives 7 + 4 + 4 + 6 + 9 + 3 passed. Full gate passed 386 source and 386 installed, no failures or skips.  Next · M13-01 common inputs. Keep M11-08 independent.

## M13-01 attempt 1

2026-12-24 · Implementation · done. [Development field baseline](BENCHMARK.md#development-field-baseline) · test_field_totals_keep_missing_states_and_reject_duplicate_use passed. 18 development dates, 140 of 558 statement checks, segregated manifests, 18 exact restagings, wrong identity and vintage refusals, restricted counts, identical installed and source measurements, CLI replay and 1344/375 browser passed. Planner 18, subset 16, archives 7 + 4 + 4 + 6 + 9 + 3 passed. Full gate passed 387 source and 387 installed, no failures or skips.  Next · M13-02 normalized statements, offline only.

## M13-02 attempt 1

2026-12-24 · Implementation · done. [Standardized statement trial](BENCHMARK.md#standardized-statement-trial) · test_annual_income_rejects_dimension_loss_units_and_duplicates passed. 18 filings, 367 corroborated, 174 exceptions, 305 remaining gaps, all 40 matched diagnostics with exceptions. 19 negative checks and a portable local round trip, matching exports, installed replay and Chrome 1344/375 passed. Independent vendor untested. Planner 18, subset 16, archives 7 + 4 + 4 + 6 + 9 + 3 passed. Full gate passed 388 source and 388 installed, no failures or skips.  Next · M13-03 portable eligibility, then development measurement.

## M13-03 attempt 1

2026-12-24 · Implementation · done. [Portable earnings trial](BENCHMARK.md#portable-earnings-trial) · test_parent_and_basic_numerator_are_separate_controls passed on two presentations. Four new historical metrics with or without the provider and no thesis. Legacy failure isolation and restoration passed. TXN stayed withheld. Source and wheel, CLI replay and Chrome at 1344/375 matched. Planner 18, subset 16, archives 7 + 4 + 4 + 6 + 9 + 3 passed. Full gate passed 390 source and 390 installed, no failures or skips.  Next · M13-04 development panel measurement.

## M13-04 attempt 1

2026-12-24 · Implementation · done. [Development transfer results](BENCHMARK.md#development-transfer-results) · test_development_roster_never_admits_reserved_rows and test_earnings_help_has_demo_policy_and_development_flags. Installed panel 18/20, nine pairs, seven unaided statement pairs and two unaided annual common pairs. One assisted forecast pair. Sealed PG. Pinned baseline, exact source and wheel report, unchanged replay, 19 provider negatives, rollback, isolation and offline 1344/375 browser checks passed. Planner 18, subset 16, archives 7 + 4 + 4 + 6 + 9 + 3 passed. Full gate passed 392 source and 392 installed, no failures or skips.  Next · M13-05 freeze and readiness assessment.

## M13-05 attempt 1

2026-12-24 · Implementation · done. [Frozen development run](BENCHMARK.md#frozen-development-run) at 88d59d4. Repeated the 18-date installed comparison with identical JSON and HTML, exact replay and 1344/375 checks. Verified annual common results for both additional pairs by rational arithmetic. Separate CAT success and DHI refusal replayed. Preserved TXN, all 12 Costco checks and PG isolation. Rechecked test_development_roster_never_admits_reserved_rows. Distribution settlement and recognized lease split still fail the [resumption conditions](BENCHMARK.md#operating-eligibility-after-the-freeze). No new M9B-04 run. Planner 18, subset 16, archives 7 + 4 + 4 + 6 + 9 + 3 passed. Full gate passed 392 source and 392 installed, no failures or skips.  Next · independent M11-08 review and verified operating evidence before resuming M9B-04. No eligible automatic task.

## Review 10310c9

[Review and findings](reviews/10310c9/README.md) · [Eight new cases](reviews/10310c9/acceptance_cases.py) · [M14](../ACCEPTANCE.md#m14-transfer-beyond-microsoft)

Reviewed `10310c96ec60e31b1dff65dc5e6b291a6b50985e`. Passed 392 application tests and 41 independent cases from source and the installed wheel, plus 18 planner tests. Reproduced six conditional values and 108 sensitivities. The 2025 base moves from 176.09 to 106.49 solely by changing flat continuation to fade under the revised inputs. M11-08 remains open for private evidence and economic review. M9B-04 remains blocked. PG stays sealed.

The standardized reader corroborated 367 of 389 available observations within its candidate set. The comparison still computed the entire native result. M14 measures avoided work and transfer while preserving the M13 freeze. No financial defaults, acquisition permissions, issue states or owner decisions changed.

## M14-01 attempt 1

2026-12-24 · Implementation · done. [Blocking inputs](BENCHMARK.md#blocking-inputs) · test_repair_sets_preserve_alternatives_without_double_counting_pairs. Reviewer baseline 392 source and wheel, planner 18 and archives 41. Reproduced all 846 slots, 152/174 outside the mapping. Withdrew and restored all 541 observations and 20 annual inputs. Matched frozen outputs and original operating gaps, exact installed replay and 1344/375 browser. No new M9B-04 evidence. Planner 18, subset 16, archives 7 + 4 + 4 + 6 + 9 + 3 + 8 passed. Full gate passed 393 source and 393 installed, no failures or skips.  Next · M14-02 provider reuse.

## M14-02 attempt 1

2026-12-24 · Implementation · done. [Normalized execution](BENCHMARK.md#normalized-statement-execution) · test_provider_first_revocation_precedes_financial_reads and test_provider_first_never_uses_a_changed_presentation_sign. Exact 38/38 matched checks with original extraction disabled. Measured 18 upstream parses and two targeted inventory reads. Source and installed, 203 rejection checks, export rebuild, replay, rollback and Chrome at 1344/375 passed. Planner 18, subset 16, archives 7 + 4 + 4 + 6 + 9 + 3 + 8 passed. Full gate passed 395 source and 395 installed, no failures or skips.  Next · M14-03 quote-independent annual equity attempts.

## M14-03 attempt 1

2026-12-24 · Implementation · blocked. [Annual anchors and resumption command](BENCHMARK.md#annual-anchor-attempts) · test_annual_precision_checks_exact_against_reported_counts. CVX and CAT reached parent component and gross count checks at both fiscal ends. No additional common valuation. Require the incorporated charters and class descriptions, amendments, split and award economics before testing independent forecasts and dividend parity. No acquisition. Installed unpriced 18 dates, both existing paths unchanged, TXN held, 16 withdrawals, exact replay, Windows output, 1344/375 browser and 12 Costco controls passed. Planner 18, subset 16, archives 7 + 4 + 4 + 6 + 9 + 3 + 8 passed. Full gate passed 398 source and 398 installed, no failures or skips.  Next · M14-04 reverse residual growth.

## M14-04 attempt 1

2026-12-24 · Implementation · done. [Growth challenge](BENCHMARK.md#growth-challenge) · test_business_growth_inverse_preserves_the_zero_growth_boundary and test_business_growth_refuses_singular_or_unverified_inputs. Reproduced both inverse checks within a cent, all 108 trials unchanged and 10 added annual bridges. Independent rational checks, permission withdrawal, exact replay, source and wheel equality, Chrome 1344/375 passed. Planner 18, subset 16, archives 7 + 4 + 4 + 6 + 9 + 3 + 8 passed. Full gate passed 400 source and 400 installed, no failures or skips.  Next · M14-05 isolated restricted replay and reviewer handoff.

## M14-05 attempt 1

2026-12-24 · Implementation · done. [Restricted replay](BENCHMARK.md#restricted-replay) · verified 10310c9 in isolation. Original wheel 392, planner 18 and archives 41 passed. Exact CLI replay, four class and twelve event withdrawals across the two dates, restoration, price revocation, later election reversal, both TXN refusals and ten entry probes passed. Private instructions exercised locally. Re-rendering key-sorted JSON separately changes order. Planner 18, subset 16, archives 7 + 4 + 4 + 6 + 9 + 3 + 8 passed. Full gate passed 400 source and 400 installed, no failures or skips.  Next · independent M11-08 and missing class evidence for M14-03. No eligible automatic work remains.

## Review a85733e

[Independent review](reviews/a85733e/README.md) · [Controls](reviews/a85733e/acceptance_cases.py) · [M15](../ACCEPTANCE.md#m15-annual-evidence-and-transfer)

Reviewed `a85733e3fa10dc5d50a51c667f51219572d43d93`. Source and installed wheel each passed 400 application tests and 41 prior archive cases. The planner passed 18. Four new controls reproduced the finite extension and inverse arithmetic. One new overlapping history withdrawal failed on both installations, giving 45 passed and one failed across the expanded independent suite. No evidence of an actual omitted Microsoft event. M11-08 remains open pending repair, independent inspection of the private evidence and economic review. The two-company annual attempt lacks both required documents and an executable transition from portable evidence to an eligible forecast. Keep M14-03 and M9B-04 blocked. PG remains sealed. No additional acquisition or deployment follows.

## M15-01 attempt 1

2026-12-24 · Implementation · done. [Filing history recheck](BENCHMARK.md#filing-history-recheck) · test_missing_history_page_is_not_a_clean_event_search failed on c5d5a8c in source and wheel, 45 other cases passed. test_nonempty_recent_requires_history_even_at_boundary now passes on removal and restoration. Source and wheel matched over 18 dates. Original private replay, withdrawal, TXN, reversal, boundaries and 108 scenarios reproduced. Current dated eligibility fell from two to zero due to missing history, an additional boundary filing and incomplete later vintage. M14-03 unchanged. Planner 18, subset 16, archives 7 + 4 + 4 + 6 + 9 + 3 + 8 + 5 passed. Full gate passed 403 source and 403 installed, no failures or skips.  Next · M15-02 shared annual inputs.

## M15-02 attempt 1

2026-12-24 · Implementation · done. [Annual claim routing](BENCHMARK.md#annual-claim-routing) · test_competing_claim_cannot_be_silently_omitted and test_link_is_a_lead_until_its_instrument_is_present. Original CAT had portable EPS with no claim attempt. All eight supported annual inputs now reach attribution. Matched original Microsoft snapshots and both endpoint amounts in the frozen control only. Current allocation withheld. TXN participation preserved. Restored removed earnings, movements and submission evidence. Source and wheel matched over 18 dates. Five missing exhibits and the class gaps keep M14-03 blocked. Planner 18, subset 16, archives 7 + 4 + 4 + 6 + 9 + 3 + 8 + 5 passed. Full gate passed 406 source and 406 installed, no failures or skips.  Next · M15-03 fiscal-end forecasts.

## M15-03 attempt 1

2026-12-24 · Implementation · blocked. [Fiscal research boundary](BENCHMARK.md#fiscal-research-boundary) · test_fiscal_projection_independent_distribution_and_no_stub and test_fiscal_rejects_incomplete_flows_and_dated_or_conflicting_assumptions. Installed annual-only CLI and source reproduced identical results and replay. Eight fiscal candidates, no eligible result. Two observed annual inputs passed arithmetic and withdrawal. Reproduced both frozen paths, 108 cases, original and current Costco controls, TXN refusals and Chrome 1344/375. Require positive allocation, economic terms, fiscal thesis and installed withdrawal proof. No M14-03 resumption. Planner 18, subset 16, archives 7 + 4 + 4 + 6 + 9 + 3 + 8 + 5 passed. Full gate passed 408 source and 408 installed, no failures or skips.  Next · M15-04 like-for-like normalization comparison.

## M15-04 attempt 1

2026-12-24 · Implementation · done. [Equivalent annual execution](BENCHMARK.md#equivalent-annual-execution) · test_signed_outside_loss_is_consumed_only_at_original_scope and test_revocation_precedes_annual_export_lookup. Source and wheel JSON and HTML matched. Exact financial parity, 28 corroborated roles and eight exceptions on eight dates, ten excluded. No savings, 2,417,997 extra bytes. Cold export and staging reproduced. Replayed and rolled back, zero observed false acceptances. Chrome at 1344/375, TXN, Costco and 108 frozen scenarios passed. No change to class or economic coverage. Planner 18, subset 16, archives 7 + 4 + 4 + 6 + 9 + 3 + 8 + 5 passed. Full gate passed 410 source and 410 installed, no failures or skips.  Next · no eligible automatic work. Require the documented evidence before M14-03 or M15-03 resumption. Preserve the independent M11-08 gate.

## Review a3d1fcf

[Review and findings](reviews/a3d1fcf/README.md) · [Additional controls](reviews/a3d1fcf/acceptance_cases.py) · [M16](../ACCEPTANCE.md#m16-restore-evidence-and-test-transfer)

Reviewed `a3d1fcfffd0a2a1029363da6332291887cd29939`. Source and wheel each passed 410 application tests and 46 previous independent cases. The planner passed 18. The expanded independent suite passed 50 and failed three in both installations. Two failures concern portable lookups of older linked filings and one concerns amendment token spacing. The original withdrawal defect is fixed. Both Microsoft dates remain ineligible for new screens. M11-08 remains open.

M16-04 requires the two technical repairs and new permitted evidence for missing history or a separately authorized, bounded retrieval. No new intake granted by this review. The M15 equivalent-output provider path added work with no additional valuation. Keep it optional. Retain PG and all independent, financial and owner gates.

## Product reset

Owner-directed change after [793145e](https://github.com/prashsub/AccountingForValuation/commit/793145ee4ec6df5da368d0c078c0202b7f8406be). Prioritize [R1 and R2](../ACCEPTANCE.md#r1-and-r2-delivery-rules) using the [single-ticker research decision](ADR-011.md). No valuation implementation, financial default or investment approval is claimed by this handoff.

M16-01, M16-02 and M16-03 moved from todo to paused. M16-04 moved from [blocked](#review-a3d1fcf) to paused. Resume only on explicit owner direction, retaining the evidence condition for the last row. No automatic resumption after R2. Existing M9B-04, M14-03 and M15-03 blocks and all owner and review decisions remain in force. No acquisition or SEC contact authorization. Keep PG sealed.

At the reset baseline, 410 application tests passed in the last independent source and wheel review. The expanded independent suite had 50 passes and three failures across two known defects. Compare by test ID and cause. Keep the failures visible. R1 and R2 must never turn frozen Microsoft replays into new purchase screens.

Reset verification · Planner reports 83/101 complete with R1-01 first, R2-01 independently eligible and all four M16 rows paused. All 25 planner tests, planner lint, new document links and the six-task stop simulation passed. The original 410 application tests passed from source. The archive reproduced 50 passes and the same three failures. No application code or installed package changed.

## R1-01 attempt 1

2026-12-24 · Implementation · done. Installed `valuation evaluate MSFT --as-of 2025-12-19` and 2026-12-18 outside checkout with local lxml. One assisted issuer, two fiscal ranges, no prices or strict admissions. 4.60 and 3.51 seconds respectively after profile setup. Test `test_annual_screen_reconciles_residuals` and [baseline IDs and setup](TICKER.md). Planner 25 and evidence subset 16 passed. Independent archives on source and wheel retained 50 passes and the same three open failures. Full gate passed 412 source and 412 installed, no failures or skips.  Next · R1-02.

## R1-02 attempt 1

2026-12-24 · Implementation · done. After 0e7617b the installed two-date screen survived loss of price permission and interim-only withdrawal. Metric revocation and missing manifest, terms or inventory withheld the range. Reversal restored the identical row, including after a later filing. 3.87 s initial and 3.38 s unchanged with no analyst edits. Both TXN allocations withheld, both Costco controls reproduced. Test `test_claim_bounds_and_policy_isolation`. Combined one-off differences below one cent per share on both dates. Full vesting moved both bases by more than one dollar. Planner 25 and evidence subset 16 passed. Independent archives on source and wheel retained 50 passes and the same three open failures. Full gate passed 414 source and 414 installed, no failures or skips.  Next · R1-03.

## R1-03 attempt 1

2026-12-24 · Implementation · done. After b89c9ff one assisted issuer, two indicative ranges and two dated matches through the installed CLI. No verified values. Offline Chrome at 375 and 1344 px matched both reports and a no-price case. Keyboard, width and offline assertions passed. `test_report_canonical_order_on_cache_hit` addresses export ordering. First 7.39 s and refresh 4.80 s with identical earlier bytes after the later run. In-place quote withdrawal and restoration left paths and identity fixed. 108 frozen sensitivities and both Costco controls reproduced. Planner 25 and evidence subset 16 passed. Independent archives on source and wheel retained 50 passes and the same three open failures. Full gate passed 416 source and 416 installed, no failures or skips.  Next · R2-01.

## R2-01 attempt 1

2026-12-24 · Implementation · done. After 9eb6d70, rebuilt five and six original annual periods and both legacy controls with the installed modules. Earlier annual series identical. Removed original with later comparative present failed closed. See `test_later_comparative_cannot_rewrite_original`, `test_fixed_book_fade_control` and [economic bridge](TICKER.md#why-the-frozen-path-falls). Planner 25 and evidence subset 16 passed. Independent archives on source and wheel retained 50 passes and the same three open failures. Full gate passed 418 source and 418 installed, no failures or skips.  Next · R2-02.

## R2-02 attempt 1

2026-12-24 · Implementation · done. After 74733b4, installed business-1 runs without any market path produced two dated ranges. Neutral issuance, book, growth, payout and residual checks passed. Maximum absolute distribution difference below 2e-13 USD/share over 108 new trials, separate from the legacy freeze. Offline Chrome verified both views at 375 and 1344. `test_business_parity_on_filed_annual_inputs` and [price-free thesis](TICKER.md#business-experiment-before-price). Planner 25 and evidence subset 16 passed. Independent archives on source and wheel retained 50 passes and the same three open failures. Full gate passed 420 source and 420 installed, no failures or skips.  Next · R2-03.

## R2-03 attempt 1

2026-12-24 · Implementation · done. After the a126ac7 price-free freeze, ran `valuation evaluate MSFT --as-of 2025-12-19` and `2026-12-18` from the installed wheel. One assisted issuer, two matched indicative ranges, zero pair refusals, zero new strict admissions. Both base inverses and four alternatives repriced within one cent. Profiles, paths, stress grids, histories and bridges matched the unpriced freeze exactly. First command 7.56 s, later including original-date attribution 10.25 s and unchanged earlier replay 5.69 s. No new analyst intervention after setup. Earlier exports byte-identical after later filing. Offline Chrome matched full JSON at 375 and 1344 px. Withdrawal and restoration, two TXN refusals, both Costco controls and 108 original sensitivities verified. `test_expectations_reprice_without_revising_the_explicit_path` and [review evidence](TICKER.md#end-to-end-comparison-and-independent-review). Planner 25 and evidence subset 16 passed. Independent archives on source and wheel retained 50 passes and the same three open failures. Full gate passed 422 source and 422 installed, no failures or skips.  Next · independent review only. No R3, M16, issuance of decisions or acquisition.

## Review 46f3437

2026-12-24 · Independent [R1 and R2 review](reviews/46f3437/README.md). Source and isolated wheel each passed 422 application and 12 new public checks. Planner passed 25. Existing archives retained 50 passes and three known failures. Reconstructed six dated estimates and 108 scenarios. The annual anchor implies a remaining-period contraction after each reported Q1. Retain indicative status only. Private evidence and price provenance were outside review. No task or gate changed.

## R2-04 verified

Fast-forwarded through 1c6ee54. Baseline 422 source and installed, 25 planner and 62 independent passes plus three unchanged failures. Two installed, quote-free interim bridges reconciled at 2025-12-19 and 2026-12-18. Later inventory substitution withheld the forecast. Both desktop and mobile checks passed. See `test_first_year_seasonality` and `test_september_direct_movements_are_not_dividends`. See [method and commands](GROWTH.md). Source and fresh isolated wheel each passed 425 application tests, including 16 boundary cases. Planner 25 passed. Ten independent archives on both installations gave 62 passes including 12 reviewer checks and the same three [open failures](TICKER.md#inherited-controls).

## R3-01 verified

After bccf431 two installed, price-free one-year estimates produced six dated anchors checked against E/r. Swapping the real historical closes or removing price left all anchors identical. Absent persistence withheld the anchor only. Desktop and mobile parity passed. See `test_capital_charge_resets_with_the_hurdle`. See [method and commands](GROWTH.md). Source and fresh isolated wheel each passed 426 application tests, including 16 boundary cases. Planner 25 passed. Ten independent archives on both installations gave 62 passes including 12 reviewer checks and the same three [open failures](TICKER.md#inherited-controls).

## R4-01 verified

From 2070600 both installed dates preserved the R3 freeze. All six conditional inverses passed payout and independent decimal reconstructions within one cent. Missing or revoked permissions, wrong instrument, split or session suppressed comparison. Desktop and mobile parity passed. `test_inverse_of_accounting_anchors` and `test_growth_refusals` cover declines, convergence and instability. See [method and commands](GROWTH.md). Source and fresh isolated wheel each passed 428 application tests, including 16 boundary cases. Planner 25 passed. Ten independent archives on both installations gave 62 passes including 12 reviewer checks and the same three [open failures](TICKER.md#inherited-controls).

## R5-01 verified

From 7227c78 both installed runs retained all six inverses. Decimal checks across 42 cases found 33 adjacent crossings, eight unreachable and one search bound (longer diagnostic confirmed a later crossing). Eighteen positive spreads passed the funding recurrence and limiting retention check. Desktop and mobile parity passed. See `test_equity_funding_uses_the_first_increment` and `test_finite_growth_is_not_a_perpetuity`. See [method and commands](GROWTH.md). Source and fresh isolated wheel each passed 430 application tests, including 16 boundary cases. Planner 25 passed. Ten independent archives on both installations gave 62 passes including 12 reviewer checks and the same three [open failures](TICKER.md#inherited-controls).

## R6-01 verified

From 4fc7f37 the two installed dates passed three- and five-year comparisons at all three hurdles. Ten years unavailable, with five and four missing endpoints. See `test_reported_annual_residual_window_counts_intervals` and `test_residual_history_uses_lagged_equity`. After staging the two quarterly inventories and entering dated persistence judgments, no manual edits on refresh. First pair 12.1 and 15.8 seconds, including attribution on the later run. Socket-denied reverse-order replay 17.0 then 7.4 seconds produced byte-identical HTML and JSON. Withdrawing market access removed price outputs and preserved both freezes. All three change bridges reconciled within one cent. Chrome at 375 and 1344 pixels passed parity, keyboard and overflow checks. Both original R2 commands retained financial outputs and 108 sensitivities, with new source-based cache identities. Zero strict admissions. Review [scope and limits](ROADMAP-HANDOFF.md#r25-through-r6-review). See [method and commands](GROWTH.md). Source and fresh isolated wheel each passed 433 application tests, including 16 boundary cases. Planner 25 passed. Ten independent archives on both installations gave 62 passes including 12 reviewer checks and the same three [open failures](TICKER.md#inherited-controls).

## R7-01 verified

After 1feb654 both unchanged installed COST commands stopped on profile selection before calculation. See [original outcomes, periods and recovery](WATCHLIST.md). Two prior lease controls reproduced. Baseline 433 application passes in each of source and fresh wheel, 16 boundary, planner 25, independent 62 passes and [three inherited failures](TICKER.md#inherited-controls) in both environments.

## R7-02 verified

After 132102c four issuer-date decisions reproduced from original, issuer-only exports. The scoped quarterly payable adjustment reversed to an explicit unresolved recurring amount when disabled. Reopening recovered the old digest. Cross-issuer substitution failed. See [configuration](WATCHLIST.md#reusable-knowledge) and `test_nonrecurring_payable_requires_evidence`, `test_pin_scope_conflicts_and_expiry`, `test_revalidate_new_period_and_amendment`. Targeted 30 passed including the 16 boundaries. Full R7A gate at the dimensional checkpoint.

## R7-03 verified

From f5332f9 two installed [weekly anchors](WATCHLIST.md#weekly-transfer) passed independent decimal recomputation at three hurdles and unchanged unpriced replay. No compatible quotes. Disabling the rule preserved reconciliation and withheld the later estimate. Both original Microsoft freezes, anchors and inverse results reproduced. All four 375/1344 browser checks passed. See `test_weekly_equity_charge_excludes_payable_once`. Source and fresh wheel 437 passed each. Planner 25 and boundaries 16 passed. Both independent runs retained 62 passes and [three inherited failures](TICKER.md#inherited-controls).

## R7-04 verified

After 799523d the [local projections](WATCHLIST.md#local-dimensional-view) traced the distribution adjustment to three original roles and compared four distinct parent balances across two companies. Each trailing numerator tied to exactly three contexts. Permission withdrawal, combined units and duplicate guard tested. See `test_metric_comparison_rejects_duplicate_grain_and_unit` and `test_effective_alias`. R7A source and fresh isolated wheel each passed 439. Four installed runs at both widths, two legacy lease replays, 108 R2 checks and both Microsoft freezes passed. Planner 25 and boundaries 16 passed. Both independent runs retained 62 passes and [three inherited failures](TICKER.md#inherited-controls).

## R7-05 verified

From 5213f62 ten installed slots, ten tied parent balances, four indicative anchors, two comparisons, six valuation refusals and no errors. See [onboarding evidence](WATCHLIST.md#annual-transfer-and-recovery) and `test_parent_reconciliation_requires_the_outside_component`. Paired CLI seconds and unchanged in-process repeat seconds respectively for COST 4.11/0.43, MSFT 15.44/16.86, TXN 2.27/0.87, CVX 3.34/1.90 and CAT 4.71/1.91. No repeat edits. Exact JSON equality and both widths passed. R7B 440 source and 440 fresh installed. Original controls retained. Planner 25 and boundaries 16 passed. Both independent runs retained 62 passes and [three inherited failures](TICKER.md#inherited-controls).

## R7-06 verified

From 2da6202 both dates each had 10 attempts, 10 reconciled fundamentals, 9 parent balances, 2 anchors, 1 permitted comparison with implied growth, 8 valuation refusals and 0 errors. Distinct issuer counts are the same. All assisted. Earlier five retained identical measures. [Onboarding log](WATCHLIST.md#ten-company-transfer). Paired CLI/repeat seconds for UNP 2.46/0.79, CMG 2.73/0.58, JNJ 3.00/1.27, DHI 2.14/0.90, WM 4.61/1.83. Zero repeat edits. See `test_consolidated_balance_cannot_become_parent_without_evidence`. Both widths passed for all 20. Preserved original lease and R2 controls. 441 source and 441 installed. Planner 25 and boundaries 16 passed. Both independent runs retained 62 passes and [three inherited failures](TICKER.md#inherited-controls).

## R7-07 verified

From ec603b2 the installed [two-date command](WATCHLIST.md#run-the-two-date-study) took 26.38 s cold, 2.81 s with 20 reused accounting snapshots and no edits. Byte-identical HTML and JSON on replay, matching embedded data. All 10 issuers assisted. Across 20 attempts, 20 reconciled fundamentals, 18 parent balances, 4 indicative anchors, 2 matched closes with growth, 16 valuation refusals and no processing errors. See [gaps and recovery](WATCHLIST.md#read-the-coverage). Desktop 1344 and phone 375 passed sorting, filters, keyboard, filing and judgment checks. Price removal, permission withdrawal and restoration each reused all 20 with forward computation disabled. Removing one company file produced two isolated errors, leaving 18 unchanged. See `test_watch_refusals_do_not_count_as_anchors` and `test_company_permission_withdrawal_and_isolated_read_error`. R7C source and fresh isolated wheel each passed 445 application tests. Both original R6 HTML and JSON pairs replayed byte for byte. Preserved 108 R2 trials and both legacy lease controls. Explicit R2 review 12 passed each. Planner 25 and boundaries 16 passed. Both independent runs retained 62 passes and [three inherited failures](TICKER.md#inherited-controls). Stop before R8. Preserve review and owner gates.

## R8-01 verified

After 4db677c the unchanged 5b5dc2f wheel reproduced [R7 totals](WATCHLIST.md#read-the-coverage) and both exports byte for byte. Baseline source and fresh wheel 445 passes each, planner 25, boundary 16, both independent runs 62 passes plus [three inherited failures](TICKER.md#inherited-controls). At 375 and 1344 pixels the real dialog failed reading basis without anchors. With local Playwright run `node tools/check_watch.cjs path/to/watchlist.html` on the private R7 data rendered with this code and again with a copy of the business persistence decisions emptied. Both widths passed embedded JSON parity, earnings-only reasons and neighboring detail checks. Test also exercises priced, partial and failed rows. Actual earnings-only runs count fundamental evidence and refuse the anchor. `python -m pytest -q tests/test_watch_transfer.py` passed 13 including `test_earnings_only_keeps_evidence_without_pricing`. Full final gate at R8-07.

## R8-02 verified

After 562980b [claim check, evidence and replay](REFRESH.md#market-compatibility). On original snapshots the first weekly date reached the matcher and lacked a corroborated session. Later cash settlement and interest sensitivity verified, median carry comparison withheld. Both original business comparisons exact at all three hurdles, payout repricing within one cent. Altered security, currency, split, basis, session and snapshot refused. Revocation prevented market access and restoration recovered both. `python -m pytest -q tests/test_watch_transfer.py` 15 passed including `test_watch_price_rejects_changed_freeze` and `test_claim_rejects_split_or_quote_basis`. Two priced slots, no added quotes.

## R8-03 verified

From 2c26297 [discovery](REFRESH.md#filing-discovery) reproduced latest filings on all 20 slots and repeat identifiers. Eight profiles with empty scopes. TXN 2026-10-23 through 25 selected June, September, September with two distinct September decisions. Real WM annual and CVX interim amendments blocked at availability. Prior profiles retained. `python -m pytest -q tests/test_refresh.py tests/test_watch_transfer.py` 17 passes including `test_latest_as_of_weekly_comparative` and `test_amendment_becomes_blocking_only_on_availability`.

## R8-04 verified

From 707b8d0 inventoried 16 annual-only slots before 22 bounded live requests for eight issuer facts exports and 14 missing primaries. Staged twice with the optional reader. [Instructions and gaps](REFRESH.md#recovering-later-periods). Both dates each have seven nine-month bridges and one current annual case. All 16 trailing parent numerators and latest balances reconciled, including the two previously consolidated-only annual presentations with independent later evidence. Preserved original annual claims. No valuation inferred. All 16 reused identically. `python -m pytest -q tests/test_refresh.py tests/test_watch_transfer.py` passed 18 including `test_trailing_parent_net_after_minority`.

## R8-05 verified

From d67573e a new standalone pair passed independent Decimal checks from original amounts at all six hurdles. Owner earnings, E/r, residual and payout identities, dated detached entitlement and round-trip verified. No authorized corroborated market pair for the new issuer. Each 10% trace had 24 calculation observations and separate EPS and movement checks. [Local decision and reusable identity](REFRESH.md#interventions-and-the-standalone-case) reproduced derived, confirmed and rejected cases on both dates, local exclusion, conflict refusal and exact reversal. Original four anchors and both inverse tables unchanged. `python -m pytest -q tests/test_refresh.py tests/test_watch_transfer.py tests/test_growth.py` 31 passed in two runs including `test_signed_pattern_requires_both_roles_and_reverses` and `test_detached_cash_timing`.

## R8-06 verified

After eec8029 [offline command and staged proof](REFRESH.md#one-local-command). One additional bounded Q2 capture, cumulative 23 live requests. Separate staged TXN progression with empty scopes and identical settings on each run. One newly processed Q3 and one retained filing, then two cache hits. Withdrawal of one inventory invalidated one of two dates. Restoring it reproduced both. Actual annual/interim amendment controls retained. Price absence, revocation and recovery reused 20/20 without a forward call. Metric withdrawal or missing company file isolated two slots with 18 peers unchanged. `python -m pytest -q tests/test_refresh.py tests/test_watch_transfer.py` passed 21 including `test_refresh_current_survives_interruption`. Final installed rerun at R8-07.

## R8-07 verified

After 0d5e143 see [coverage, effort and shortfalls](REFRESH.md#measured-coverage). Installed `valuation refresh --offline --growth --config "private-profile.json"` took 28.62 s with empty output and 6.90 s with 20 hits. Byte-identical HTML and JSON on repeat and against the original installed run. All 20 reconciled, six anchors, two matched growth comparisons, 14 valuation refusals and zero processing errors. Attribution and embedded data checked. `node tools/check_watch.cjs path/to/watchlist.html` and Chrome at 375 and 1344 passed. Staged TXN advanced one real filing without edits, then both dates reused. Price withdrawal, revocation, recovery and isolated failure passed. Six new Decimal cases, unchanged earlier controls including 108 R2 trials and both lease controls. See `test_audit_counts_outside_applications_separately_from_valuations`. [Public commands](../ACCEPTANCE.md#public-commands) and [fresh wheel](../ACCEPTANCE.md#installed-wheel-and-financial-controls) passed with 455 application tests each. Explicit 46f3437 subset 12 passed each. Planner 25 and boundaries 16 passed. Both independent runs retained 62 passes and [three inherited failures](TICKER.md#inherited-controls). No blocked R8 rows. Keep the review gates and stop before R9.

## R9-01 verified

Integrated 79cb097. Reproduced 57e8c59 before code changes. Source and fresh wheel 455 passes each. Exact R8 HTML and JSON, price rights, isolated failure, six Decimal checks, 108 R2 and two lease controls passed. Planner 25 and boundaries 16 passed. Both independent runs retained 62 passes and [three inherited failures](TICKER.md#inherited-controls). [Structured import and replay](INVESTOR-REVIEW.md#local-closing-observations) attempted all 20, four original receipts reproduced both MSFT closes. No new market coverage. All 18 malformed receipt checks refused. Withholding, grant revocation, missing export and restoration reused all 20 snapshots, matching original inverse rows on restoration. `python -m pytest -q tests/test_market_bulk.py tests/test_watch_transfer.py tests/test_refresh.py` passed 25 including `test_receipt_mirrors_do_not_create_another_origin`.

## R9-02 blocked

After 5b6ddd3 the [weekly sensitivity and standalone basis](REFRESH.md#market-compatibility) reproduced independently with Decimal at all three rates for both dates, including both later interest endpoints, treasury net deliveries, credits, transaction exclusions and one detached payment. Preserve each original anchor. Rejected four uncorroborated sessions. Both MSFT controls passed. `python -m pytest -q tests/test_market_bulk.py tests/test_watch_transfer.py tests/test_growth.py tests/test_refresh.py` passed 38 including `test_unconfirmed_range_cannot_authorize_a_comparison`. No new real matched or conditional comparison. Need two permitted independent raw receipts for at least one COST or UNP session. [Import and restore grants](INVESTOR-REVIEW.md#local-closing-observations), rerun `valuation refresh --offline --growth --config private-profile.json`, check each gap and inverse and rerun R9-07. Count only bounds on compatible claims as conditional.

## R9-03 verified

After b472603 [participating units](INVESTOR-REVIEW.md#participating-units) reconciled annual, comparative and current common earnings, dividend equivalents, residual book basis and direct equity on both TXN dates. Annual option exercises, RSU vesting and treasury releases compared independently. One later displayed gross share difference and a trailing cash versus debit difference remain visible. No inference of withheld quantities from reported millions. No admission of all instruments or forward estimate. `python -m pytest -q tests/test_filed_bridge.py tests/test_market_bulk.py tests/test_watch_transfer.py tests/test_refresh.py` passed 29 including `test_no_book_inference_from_income` and interval overlap refusal.

## R9-04 verified

After 701e891 [share movement controls](INVESTOR-REVIEW.md#retirement-and-treasury-checks) tied all six WM parent rolls and bounded count remainders at disclosed precision. Six UNP confirmations and both CMG current-column rejections. Rolled back all six profile decisions and recovered the previous snapshots. CMG mixed-year replacement withheld. Later optional no-dividend estimate passed three independent Decimal equity calculations with 22 source inputs at the middle hurdle. Default funding refusal preserved. WM annual replacement pricing and purchase timing unresolved. `python -m pytest -q tests/test_filed_bridge.py tests/test_growth.py tests/test_watch_transfer.py tests/test_refresh.py tests/test_market_bulk.py` passed 41 including `test_treasury_precision_and_near_miss`.

## R9-05 verified

After 9504e2e [activity treatments](INVESTOR-REVIEW.md#activity-bridges) tied eight reported earnings spans. Mixed tax precision reconciled, six CAT cash rows explained, DHI parent and outside residuals zero in both annuals. Six JNJ spans refused incomplete outside allocations. All eight predecessor snapshots restored. Show the single-line sensitivity separately, no new eligible investments or per-share estimates. `python -m pytest -q tests/test_filed_bridge.py tests/test_growth.py tests/test_refresh.py tests/test_market_bulk.py tests/test_watch_transfer.py` passed 42 including `test_reject_inferred_parent_scope`.

## R9-06 verified

After 9e5bd13 the [rolling trial](INVESTOR-REVIEW.md#rolling-trial) processed three real staged inventories on two independent clocks. Nine unchanged peers at every step. Recovery reproduced both exports. `python -m pytest -q tests/test_rolling.py tests/test_refresh.py tests/test_market_bulk.py` passed 14 including the incompatible session checks. Source and isolated wheel passed 465 each before the final clock regression. See R9-07 for the cumulative rerun.

## R9-07 verified

After 391aa33 see the [20-slot comparison, reversal and independent checks](INVESTOR-REVIEW.md#two-date-results). R9 remains open on [R9-02](#r9-02-blocked). No new matched pair. Run `valuation refresh --offline --growth --config private-profile.json` twice and `node tools/check_watch.cjs path/to/watchlist.html` with local Playwright and Chrome. Installed fixed trial 42.50 seconds with zero hits, 7.62 with 20. Identical exports. Two separate staged issuers, correction, source drill-down, recovery and keyboard checks at 375 and 1344 passed. All 21 reference anchors, six conditional endpoints and six inverses checked. Unchanged R6 economic attribution, 108 R2 trials and both lease controls passed. The 46 focused tests in test_rolling, test_filed_bridge, test_growth, test_refresh, test_market_bulk and test_watch_transfer include `test_interim_receipt_tracks_selected_accession_only` and `test_session_failure_stays_with_issuer`. [Public and clean installation checks](../ACCEPTANCE.md#public-commands) passed with 468 application tests in each environment, 16 boundaries and 25 planner checks. Independent 46f3437 subset 12 passed each. Both archive runs had 62 passes, one parametrization warning and [three inherited failures](TICKER.md#inherited-controls). Withhold the affected page-partition and spaced amendment cases. Keep all independent decisions open. Stop before R10.

## R9-08 verified

Reproduced b6edc47 with 468 source passes. [Policy](ADR-012.md) tested on both original matched sessions. A and B reproduced each R6 pricing calculation with both or one of the approved filing observations. Manual-path isolation, legacy single-source refusal, withdrawal, adjustment, conflict and revocation controls preserved both freezes. No additional market evidence inferred. `python -m pytest -q tests/test_price_policy.py tests/test_market_bulk.py tests/test_rolling.py tests/test_refresh.py tests/test_watch_transfer.py tests/test_growth.py` passed 44 including `test_manual_copy_cannot_corroborate`. Planner passed 25.

## R9-09 verified

After e56e73c both [offline import commands](INVESTOR-REVIEW.md#versioned-price-imports) produced the same immutable index for all 20 existing attempts, including four authorized observations. No additional data rights assumed. Coverage and clearing-data limits remain explicit. `python -m pytest -q tests/test_price_policy.py tests/test_market_bulk.py tests/test_rolling.py tests/test_refresh.py tests/test_watch_transfer.py tests/test_growth.py` passed 45 including `test_csv_missing_rows_are_attempts_and_no_silent_overwrite`.

## R9-10 verified

After fb06772 the [per-issuer session inbox](INVESTOR-REVIEW.md#independent-session-progression) advanced a real matched row, restored both exports and left nine peers unchanged. `test_weekend_progression_on_receipt_only` exercises the Monday transition with a reader double. No new real Monday price claimed. `python -m pytest -q tests/test_price_policy.py tests/test_market_bulk.py tests/test_rolling.py tests/test_refresh.py tests/test_watch_transfer.py tests/test_growth.py` passed 46 including holiday, amendment and recovery checks.

## R9-11 verified

After 357ed18 reran the 20 original attempts under `tiers-1` with `valuation refresh --offline --growth --config private-profile.json`. MSFT retained A at both cutoffs. COST and UNP initially lacked permitted receipts on both dates. CMG price permission withheld. Decimal checks reproduced all COST and UNP anchors, both lower interest endpoints and the later CMG retirement estimate at all rates. Existing pricing rows unchanged. `test_unconfirmed_range_cannot_authorize_a_comparison` and all 46 focused controls passed. R9-02 remains a separate positive demonstration. Reopen on a compatible reviewed A or B observation under [ADR 012](ADR-012.md), then repeat the coverage check.

## R9-12 verified

After 5af788d the [assisted reserve](INVESTOR-REVIEW.md#annual-award-reserve) produced three additional dated anchors on two issuers. Independent Decimal reconstruction passed nine hurdle calculations. Earlier TXN failed cash coverage. Preserved 24 WM and 26 TXN calculation inputs including dimensions. Rejected swapped presentations and restored predecessor snapshots. `python -m pytest -q tests/test_award_anchor.py tests/test_price_policy.py tests/test_market_bulk.py tests/test_rolling.py tests/test_refresh.py tests/test_watch_transfer.py tests/test_growth.py` passed 49 including `test_insufficient_cash_before_award_replacement`.

## R9-02 tiered retry

The [initial failure](#r9-02-blocked) still applies to strict replay. The [approved policy](ADR-012.md) can also accept one reputable permitted observation for indicative use. The current local export has no eligible observation at either COST or UNP date. Neither a visible web price nor a manual scenario establishes import rights. The remaining requirement is a real additional matched or conditional comparison. When a reviewed receipt with explicit permissions becomes available, [import the updated index](INVESTOR-REVIEW.md#versioned-price-imports), verify grants and rights against the selected claim, run `valuation refresh --offline --growth --config private-profile.json` and independently reprice the full watchlist. Preserve the previous refusals and report updated R9-13 counts before closing.

## R9-13 verified

After 2e5f857 the [tiered results](INVESTOR-REVIEW.md#tiered-results) document the 20-slot installed trial and remaining [price blocker](#r9-02-tiered-retry). `valuation refresh --offline --growth --config private-profile.json` reproduced both exports in the fixed trial and the separate filing and session trials. A versioned correction reused 18 unaffected slots then all 20 on reversal. `node tools/check_watch.cjs path/to/watchlist.html` and offline Chrome at 375 and 1344 verified JSON, drill-down, filters and navigation. 30 anchor checks, six alternative endpoints and six payout inversions within one cent. Both legacy lease controls and 108 R2 sensitivities passed. Source and fresh wheel 476 each, planner 25, boundaries 16, focused 50 including `test_tier_summary_excludes_manual_and_conditional_from_full_matches`. Explicit 46f3437 subset 12 passed in each environment. Both complete independent runs retained 62 passes, one parametrization warning and [three inherited failures](TICKER.md#inherited-controls). No new gate closure. Stop before R10.

## R9-02 source checks

After a79956a a single observation could pass without an actual source ID. Numeric flags could also match boolean permissions. Reproduced both failures with the original permitted observations and in `test_single_observation_still_requires_source_and_origin` and `test_tier_flags_are_explicit_in_both_records`. Require a source and an origin even for manual scenarios. Check live and pinned flags separately. All four existing observations retained single-source and manual classifications in isolation. All 80 negative receipt mutations refused. Neither the structured attempts nor the older filing export supply the [missing permitted observation](#r9-02-tiered-retry). The latter has empty results for UNP and no COST entry. Keep R9-02 blocked. No new evidence, coverage or permissions inferred.

Run the [public commands](../ACCEPTANCE.md#public-commands) and [private replay](INVESTOR-REVIEW.md#local-closing-observations). Source and clean wheel 478 each, focused 52, planner 25, boundaries 16. Both independent runs 62 passes with [three inherited failures](TICKER.md#inherited-controls) and one warning, including 12 passes on 46f3437. The private watch requires the optional filing reader. Without it the diagnostic run produced 16 processing errors. With the local reader installed, all 20 rows matched a79956a exactly and both exports repeated byte for byte. Verified all 30 anchor calculations and six matched inversions within one cent. Session delivery, withdrawal, restoration and both browser widths passed.

## R9-02 settlement review

At ceddecc6 the [earlier source check](#r9-02-source-checks) gained a candidate for the earlier UNP session. Offline inspection of an official manual export passed the reference digest, archive integrity, trailer totals and unique symbol and security identifier checks. The installed exchange calendar maps the Monday settlement to the preceding Friday. A same-settlement control agrees with the prior corroborated observation. This does not independently establish the price basis of another security.

**Blocked before admission.** Verify the [clearing convention and exceptions](https://www.dtcc.com/-/media/Files/Downloads/legal/rule-filings/2021/NSCC/SR-NSCC-2021-006.pdf#page=37), [field definition](https://www.sec.gov/data-research/sec-markets-data/fails-deliver-data), exchange calendar, instrument and raw USD session basis including any substitute price. Establish applicable storage and derived personal use rights for this origin from the [dataset terms](https://catalog.data.gov/dataset/fails-to-deliver-data) and [SEC guidance](https://www.sec.gov/about/webmaster-frequently-asked-questions). No current origin approval. Keep automation disabled. The offline archive has no license, currency or fallback flag. The two copies represent one source. No grant, new index, comparison or growth result was created. Retain both COST refusals and both UNP refusals. After approval follow [versioned imports](INVESTOR-REVIEW.md#versioned-price-imports), verify just one changed receipt, run `valuation refresh --offline --growth --config reviewed.json`, independently reprice the new result within one cent, withdraw and restore just its grant, then repeat R9-13.

The isolated pre-admission profile reproduced all 20 frozen snapshots and both exports. Withdrawing the existing grants removed both MSFT matches and preserved all snapshots. Restoration reproduced both exports. Both UNP ex-rights bridges passed all three hurdles. Standalone estimates exclude merger financing and synergies. Existing six inversions, 30 anchors, 108 R2 sensitivities, accounting correction and reversal, and both offline browser widths passed. [Public checks](../ACCEPTANCE.md#public-commands) gave 478 passes each in source and a fresh wheel, 52 focused, 16 boundary, 25 planner and 12 explicit 46f3437 checks. Both independent runs had 62 passes, one warning and the [three inherited failures](TICKER.md#inherited-controls).

## R9-02 verified

After 0450fc4 the source review and conditional owner approval resolved the [prior hold](#r9-02-settlement-review) for one specific observation. See the [basis, rights, fallback risk and counts](INVESTOR-REVIEW.md#settlement-comparison). The installed `python -m valuation.bulk_close new.json PRIVATE_STORE` import changed one receipt in the successor index. The strict two-source reader refused it. The opt-in policy admitted a Tier B comparison on the earlier UNP date. Both MSFT controls retained A. Both COST dates and the later UNP date retained D. The other 19 assessments and all 20 accounting snapshots were unchanged. No additional raw data, price or report is included here.

Run `valuation refresh --offline --growth --config reviewed.json` twice in the private study. Named grant withdrawal removed only the new comparison. Restoration and ordinary replay reproduced HTML and JSON byte for byte. Independent Decimal reconstruction verified the signed gap, detached dividend, payout inversion within one cent, retention requirements and duration bounds at all three hurdles. Across the study, 30 anchors, six interest endpoints, nine inverses, 108 prior R2 sensitivities and the R6 controls passed. Old lease IDs reject direct cross-revision replay as designed. Both rebuilds changed only revision and ID and passed current-version replay. The isolated correction retained 18 slots and reversal reused all 20. `node tools/check_watch.cjs path/to/watchlist.html` and additional offline browser checks at 375 and 1344 verified the earlier single-source result, later refusal, limitations, trace and JSON parity.

[Public gates](../ACCEPTANCE.md#public-commands) passed 478 application tests in each of source and clean wheel, 52 focused, 16 boundaries, 25 planner and 12 explicit 46f3437 checks. Both archive runs had 62 passes, one parametrization warning and [three inherited failures](TICKER.md#inherited-controls). Keep affected cases withheld and review gates open. Coverage targets remain unmet. Stop before R10.

## R10-01 evidence

Fast-forwarded from 2566892 to 91cdc93. Reproduced 478 application and 25 planner checks. [Local intake](LOCAL-LIST.md) accepts text and batched JSON. See `test_local_identity` and `test_local_input_boundary`. Verified the separate private lookup, dated control profile and unrelated marker list from an isolated wheel. Only reviewed matches resolve. The empty-folder demo and four-step replay passed. Source and wheel each passed 488 tests, 16 boundary checks passed, lint and dependency checks passed. Both immutable archive runs returned 62 passes and the same [three inherited failures](TICKER.md#inherited-controls) with one warning. Affected conclusions remain withheld.

## R10-02 evidence

Added [receipt review](LOCAL-LIST.md#check-a-closing-observation) to the existing structured import. `test_private_receipt_review` and local, bulk and permission checks passed (22). Privately reviewed the public filing terms again, isolated permitted exports, verified strict and tiered agreement and rejected an incompatible session. The installed control retained identical accounting on revocation, removed dependent price results and reproduced the originals after restoration. Independent historical challenge data correctly survive. No additional grant or guaranteed daily coverage.

## R10-03 evidence

Implemented separate security and issuer coverage in `test_separate_claim_and_issuer_coverage`. Ran the configured pilot in order at both cutoffs. Source and isolated wheel produced identical results. Compatible reviewed accounting and permitted prices replayed. Additional reconciliation and comparison targets remain unproved. Resume with authorized bulk filing captures, acceptance timestamps, amendments, contextual equity and share rolls, then separately reviewed session evidence. A directory or filing URL alone cannot establish those facts. No previous acquisition contact reused. The alternative public bulk mirror terminated HTTPS connections before catalog retrieval.

R10A checkpoint passed 490 tests each from source and isolated wheel, 25 planner and 16 boundary checks. Both archive runs matched the inherited failures above. Offline pilot reports matched byte for byte.

## R10-04 evidence

Ran `test_operating_gap_keeps_filing_lead` and attempted operating reviews in private order. The report retains separate annual, normalized and forward amounts, dilution, comparative capital evidence and unresolved review questions. Missing dated annual and interim statement bodies, amendments, tax, compensation and capital movement notes prevent additional operating bridges. Resume from those local documents. No temporary adjustment assumed.

## R10-05 evidence

Added `test_review_has_replay_scope` and a dated decision trace for existing intervention files. Replayed the [previously verified rules](INVESTOR-REVIEW.md) separately from new coverage. Reconstructed the signed outside-income inputs from pre-treatment observations. Two derivations and six confirmations across issuers matched. Eight incomplete pairs refused. Disabling restored the reported basis and reinstating matched exactly. Three established patterns remain below the five-pattern target. No new promotion. Setup time unknown.

## R10-06 evidence

Ran `test_specialized_claim_never_calls_operating_model` and attempted the specialized routes with local research leads. Withheld industrial extrapolation. Require dated parent capital, preferred and noncontrolling rights, regulatory deductions, payout constraints and consolidated investment schedules as applicable. No holding or subsidiary is summed into a portfolio value.

## R10-07 evidence

The installed study accounted for every requested spelling once per date in original order. `test_incompatible_listing` withheld unsupported instruments, ratios, standards, currencies and classes. Date-specific agreements, ordinary counts, FX and corporate-action and ownership schedules are still needed. Exposure links are review prompts only. Independently checked eligible anchors and payout inversions to one cent, funding and duration bounds. R10B/C checkpoint passed 500 each from stable source and clean wheel, 25 planner and 16 boundaries. A concurrent edit had changed the source revision during an earlier history test. Isolated rerun and both full suites passed without weakening it. Archives unchanged at 62 passes, three inherited failures and one warning per runtime.

## R10-08 evidence

Reused staged filing selection, exact-session refresh, event clocks and checked local vintages. Replayed earlier then later filings with grants off. Delivering permitted session evidence left both accounting snapshots unchanged. Revocation restored the unpriced result and repair of an isolated profile failure reproduced the original bytes. Inputs were staged manually. No live collection. `test_offline_event_recovery`, rolling and refresh tests passed including weekend progression, amendment availability and interruption. Repeated mappings needed no re-entry.

## R10-09 evidence

The [weekly review](LOCAL-LIST.md#weekly-review-on-demand) produced private HTML and JSON. `test_dashboard_escapes_private_text` checks safe embedding. A fresh versus cached display-order discrepancy reproduced in `test_dashboard_stable_after_snapshot_load` and was fixed by canonical ordering. Both source and installed trials removed one actual net-income observation from a disposable copy. The digest check withheld affected results. Restoring the original bytes restored the report. No invented correction. Offline headless Chrome at 375 and 1344 verified filtering, sorting, dated changes, funding, keyboard disclosure, evidence, JSON parity and zero outbound requests.

## R10-10 evidence

Verified every private request exactly once at each cutoff, preserving batch order and counting identified issuers separately. Delivered a local scorecard with shortfalls, timing, rule evidence, blockers and replay commands. This closes verification only. R10-03, R10-04, R10-06 and R10-07 still lack necessary financial evidence. No broader validation authorized.

The installed command matched source HTML and JSON and ran with socket operations denied. Unchanged refresh, grant and source withdrawal, correction and reversal passed. Decimal checks independently rebuilt the supported anchors, payout inversions within one cent, funding identities and duration bounds. Recomputed all 108 historical sensitivities with their separate payout checks. Original R6 economics and all separate R9 economic results matched. No further acquisition or automation.

Python 3.12.16 and pytest 9.2.0 passed 503 application tests each in source and isolated wheel, 48 focused, 16 installed boundaries, 25 planner and 12 explicit 46f3437 checks. Ruff 0.17.8 and dependency checks passed. Both archive runs retained 62 passes, the same three failures on linked-page partition and spaced amendment items and one parametrization warning. Preserve refusals. Inspected 126 wheel entries and checked marker isolation, proposed changes and network-free behavior. No private inputs in the distribution. Stop after R10D.

## R10-03 follow-up

The [local filing index](LOCAL-LIST.md#find-missing-filings-without-disclosing-a-ticker) adds cutoff-filtered accession and amendment leads and explicitly distinguishes unsupported timestamp conventions. Verified release assets against the dated manifest. Source and wheel produced the same derived index, HTML and JSON. Checks covered untrusted archives, the conservative filing lag, missing index isolation, private timeline completeness warnings and directory conflicts. Source and wheel passed 507 tests each, planner 25, boundaries 16 and the two archive runs retained 62 passes, three inherited failures and one warning. Verified mobile and desktop offline interaction, prior sensitivities, independent repricing and control economics. Filing references cannot supply the missing statement contexts. The later cutoff exceeds the release horizon. R10-03 remains blocked.

## R10-04 follow-up

Added a [separate issuer screen](LOCAL-LIST.md#screen-issuer-amounts-before-requesting-full-statements). The December snapshot is absent from the earlier cutoff. Original source rows tied to every retained observation. Seven annual, quarterly and balance fields tied independently to the existing direct filing control. Equal issuer facts across listings were deduplicated. Kept missing components, nonpositive income, mixed annual dates and balance differences visible. The accounting and price results are unchanged. Additional clean-surplus reconciliations require the actual contexts, allocation notes and equity movements. No investment verdict.

The stable tree passed 509 tests each in source and clean wheel, 54 focused installed tests, 25 planner, 16 boundary and dependency and lint checks. Archive results unchanged at 62 passes, three inherited failures and one warning each. The offline command matched the source and prior economic controls, including 108 sensitivities, independently reconstructed anchors and inversions. Chrome checks at 375 and 1344 confirmed evidence display, sorting, filtering, keyboard access, JSON parity and no outbound requests.

## R10-06 follow-up

The [bank review](LOCAL-LIST.md#review-bank-capital-separately) checks pinned regulator files, matched legal entity and exercise, actual starting capital and risk-weighted assets, hypothetical funding income and CET1 path, and the separate dated requirement components. Both original schedules reconciled. Reproduced missing evidence isolation before implementation. `test_unavailable_capital_review_isolated` and private tests covered mismatched identifiers, component reversal, revoked decisions, damaged files and restoration. No change to earnings, coverage or pricing. Require dated common deductions and payout capacity, parent obligations, minority rights and ownership schedules for remaining look-through work. R10-06 stays blocked.

## R10-07 follow-up

Reproduced and fixed the missing [listing questions](LOCAL-LIST.md#check-listing-and-exposure-leads) for unresolved receipts and a common-profile conflict with contrary class evidence. `test_unresolved_receipt_keeps_every_missing_bridge`, `test_common_profile_cannot_override_incompatible_intake` and `test_exposure_leads_do_not_cross_dates` passed. Private review found reciprocal overlap leads. Kept them advisory pending dates and ownership evidence. No aggregation. Verified the same coverage, statuses and economic results. R10-07 remains blocked on effective program terms, calendars, underlying counts, distribution and conversion rights, corporate actions and dated currency evidence.

## R10-09 follow-up

Reproduced a lost first click after typing in the filter at both widths. Blur was moving an already sorted result between pointer down and click. Leave correctly positioned rows attached. The [dashboard regression procedure](LOCAL-LIST.md#recheck-the-dashboard-after-a-change) now covers this interaction. Source browser checks passed at 375 and 1344 with first tap and click, keyboard access, filtering, sorting, disclosure, no overflow and no outgoing requests. No change to any valuation.

R10-10 recheck after R10-06, R10-07 and R10-09 passed 516 tests each on source and installed wheel, 69 focused, 16 boundaries, 25 planner and 12 explicit 46f3437 cases. Both immutable archive runs had 62 passes, three inherited failures and one warning each. No change to the linked-document and item-spacing restrictions. Lint, dependency, installed demonstrations and staged comparison passed. Reviewed 129 package entries. Source matched installed output byte for byte including socket-denied replay. Installed browser checks passed at both widths. Rechecked all 108 historical sensitivities, independent anchors, cent repricing, investment identities, duration bounds and separate R6 and R9 economics. The four evidence-blocked R10 rows remain open.

## R11 planning boundary

[Issue #6](https://github.com/prashsub/AccountingForValuation/issues/6) records the next architecture handoff under [ADR 013](ADR-013.md). Planning only. R11-01 is paused to preserve the R10D stop. Resume it as `todo` when beginning a separate R11 assignment. Keep unresolved coverage work visible. This entry records no implementation, financial approval or permission to acquire data.

## R11-01 evidence

Fast-forwarded the R10D checkpoint to 2da13d1. Reproduced 516 tests from source and a clean wheel, 25 planner and 16 boundary checks, offline demo and staged replay. Both archive runs returned 62 passes, the three inherited failures and one warning. Froze the private sample, prior hashes, review dates and scope before implementation. The first trial missed a dated alias window. Restored the verified second record from the pinned intake and retained both attempts. Installed first-pass and repeat runs used no network, reused all available accounting snapshots on repeat and retained prior economics. The [path audit](FINANCIAL-REPLAY.md) identifies the valuation embedded in the current cache. `test_denominator_includes_skipped_and_separate_claims` checks denominator preservation. Private records separate file activity, assistance, coverage and skipped stages. No change to R10 blocks.

## R11-02 evidence

Added the [opt-in financial contract](FINANCIAL-REPLAY.md#private-contract-and-rollback). `test_stage_keys_and_rollback`, `test_permission_overrides_vintage_and_content` and the scope and gap tests passed. Verified complete numeric inventory identity including dimensional and nil contexts against an original filing. Rolled the reader version forward and back without altering the prior inventory. Inspected 131 wheel entries. Old stores are unchanged.

## R11-03 evidence

The [explicit intake](FINANCIAL-REPLAY.md#explicit-filing-intake) ran from an installed wheel and empty private store. Retrieved real SEC annual, interim, event and amendment documents with their filing indexes. Compared the original and amended event and preserved both. Verified a recorded response split across pages separately from live requests. Replayed missing, corrupt, interrupted and revoked evidence, prior cutoff and restoration. Completed transfers had unique request keys. `test_budget_backoff_and_restart` and the intake, scope and store checks passed (12). Inspected the rebuilt wheel and replayed the private receipts. A subsequent request for additional originals was stopped before transmission when the process contact became unavailable. No new quote proof in this checkpoint.

## R11-04 evidence

`ledger_facts` retains raw inline observations, dimensions, unsupported transforms and competing facts. `ledger_transform` reuses the existing role sets, trailing assembly and dimensional share checks. The fresh non-control filings tied across all five periods to the earlier calculations. A missing treasury debit was resolved from the same period in a later eligible filing by a private scoped decision. Reversal, incompatible context, changed evidence, expiry and reapplication passed. Preserved distinct unavailable, extraction and equity reconciliation failures. `test_decision_does_not_travel_after_expiry` and 26 other focused checks passed. No general accounting policy change.

## R11-05 evidence

The installed offline accounts and read paths (test_no_financial_reader_fallback) retained both versions of the live case. A separate interpreter denied sockets and allowed only history, financial_store and financial_reader from the package. It recovered 27 prior-period reported measures, 28 normalized-view fields before assistance and 29 after, the original gap and the exact comparative observation, unit, context and receipt. Both identities matched source execution. An earlier date and withdrawn rights failed closed. No estimate or quote was needed. Reproduce with python -I -m valuation.ledger_cli accounts --offline --store STORE --config PLAN_OPTIONS then read with the financial ID, rights path and cutoff.

## R11-06 evidence

test_financial_only_and_explicit_policy and installed freeze --offline used a scoped opt-in treasury presentation, explicit hurdles, detached entitlement and existing one-year standalone policy. Rebuilt the same forecast and every benchmark exactly from the five new originals. Independent decimal arithmetic from annual and interim components, net deliveries, replacement, pooled tax, ACT/365 and one payment adjustment tied book, earnings, charges, residuals and all three anchors within a cent. File and socket access denied during calculation. A partial history, stale or mismatched basis, unconfirmed hurdle and quote in the statement declined. Reopening the frozen estimate checks current ancestor rights. Other presentations stay on existing paths or withhold.

## R11-07 evidence

The installed, network-denied matrix used temporary copies. Backfill requested exactly one absent index and primary. A later annual filing requested only its own pair. Each wrote two raw objects, two receipts, one inventory, one mapping and one statement. Repeat required zero requests or derived writes. Rebuilding both vintages from receipts reproduced both IDs. The later interim gap stayed explicit. A scoped parser change ran one extraction, mapping and reconciliation. Mapping alone skipped extraction. Expiry affected reconciliation only. Reversing restored the original without re-entry. An unrelated case stayed unchanged. Changing hurdles ran only the estimate. Adding an authorized existing export on a separate copy ran only comparison. Reopening presentation ran no calculations. Revocation suppressed the inverse while preserving financial and model IDs. Restoration matched. Verified test_cns_does_not_equal_settlement and test_presentation_does_not_trust_a_stale_result. This export test does not satisfy live acquisition.

## R11-08 evidence

The earlier price block cleared. The operator supplied the process contact to the private installed helper. A separately retrieved SEC settlement archive, admitted under an automatic, retention and derived-use grant reviewed before retrieval, supplied the same non-control case as the new filing originals. The first 30 transfers and one later price request each had a distinct URL digest, successful response and matching source receipt. The financial estimate preceded the price request. Its ancestors include five original annual and interim statements and their indexes. Verified previous trading session, principal exchange, class, currency, raw basis, split and detached distribution. Later publication did not enter the forecast. Tier B is indicative. Exceptional pricing cannot be ruled out from that row alone.

The installed verifier denied network access, recomputed all three inverses with decimal arithmetic and repriced within one cent. Revoking price rights on a copy removed the comparison and inverse while preserving financials and forecast. Restoring rights reproduced the original report. A source-only batch rebuild required one scoped accounting correction and explicit model assumptions. Repeat reused both. A later annual filing on a copy changed the later financial record only. The original review replayed identically. The [review packet](FINANCIAL-REPLAY.md#review-packet-for-issue-6) reports both coverage denominators. Private evidence retains receipt timestamps, original versions, exact wheel hashes, commands, cash and reinvestment comparisons and remaining gaps.

Repeated source and clean-wheel suites at 537 passes each, planner 25, boundary 16, lint, dependency and 142-entry wheel checks, installed demos, staged replay, matching HTML and JSON, 108 sensitivities and prior 20-case economics. Each archive run returned 62 passes, three inherited failures and one warning. Included test_cns_does_not_equal_settlement and test_report_preserves_gaps_and_escapes_input. No change to R10 holds. Issue 6 requires a separate independent disposition.

## R11-03 admission repair

The [independent review of 7a1d1d4](reviews/7a1d1d4/README.md) withheld acceptance. I reproduced the two substitutions offline with the real index responses. The old build accepted another issuer’s annual report as an event amendment and accepted primary HTML at schema and XML locators. I reopened intake and its downstream checks.

The [admission checks](FINANCIAL-REPLAY.md#what-the-loader-verifies) now verify the original response before retention and on reuse. The immutable member references also travel with observations when a package requires them. Seven initial cover and index cases failed before repair. Seven component cases then failed before component validation. The focused suite now passes all 23 tests including test_primary_cover_cannot_be_substituted, test_same_day_event_must_match_its_index_row and test_html_and_truncated_xml_are_not_filing_components. These are structural checks, with no invented financial observations.

On isolated copies, both reviewer substitutions now conflict. No rejected body became a verified source. A missing required component withheld the observation. Supplying the correct original amendment and a genuine annual package with six XBRL members restored verification, preserved valid IDs and allowed unchanged replay with no further requests. The tests used previously authorized recordings. The original live acquisitions and prior review archive remain unchanged.

The repaired source and fresh 143-entry wheel each passed 551 tests. Planner 25, boundary 16, lint, dependency, installed demos, staged replay and matched reports passed. Archives on both paths reproduced 62 passes, three inherited failures and one warning. Rechecked R11-04 through R11-08 in order with the repaired wheel. Independent financial reads, rollback, source-only rebuild, two-response historical backfill, later filing, live comparison, withdrawal and restoration all passed offline. The ten-attempt batch reproduced the original priced review ID. Matched runs had 709 and 382 reads, 40 and 4 writes, and eight snapshot hits on repeat. All 108 sensitivities and 20 prior cases retained their economics. The price and financial acquisitions have not been repeated. Re-review is required.

## R11-09 independent review

As the independent local Codex reviewer, I [accepted d4aaf61749c613c13db8b553be74cbecbad8a1b4](reviews/d4aaf61/README.md) after reproducing both prior substitutions and verifying recovery on recorded evidence. I rechecked the two live receipt trails, original facts, matched economics, three cent-level inversions, offline reconstruction, permissions, rollback and later filing. The three inherited archive failures and existing R10 holds remain. No new data or release permissions follow from this review.

## R12-01 evidence

Froze the local queue and exclusion reasons, ordinary candidates including unresolved cases, both cutoffs, inventory, existing permissions and empty-store proof before measuring at a3a17aa. Ran the installed local study with networking denied on empty inputs, prior leads, assisted inputs and unchanged refresh. Counted each dated security once per workload. Audit records retain denominators, effort, cache hits, missing stages and next evidence privately. Earlier manual time is unknown. Missing effective listings and dated original packages limit coverage before valuation. Screening leads earned no original credit. Independent per-share repricing passed. A test-only install withheld filing analysis without the optional filings parser. Rechecked with that dependency present.

Source and isolated wheel each passed 551 tests. Planner 25, boundaries 16, dependency checks, lint, offline examples and staged replay passed. Both archive runs showed 62 passes, one warning and the same three inherited failures in a3d1fcf. The matched comparison grants no new access. Live evidence and independent review remain pending.

## R12-02 evidence

Added [automatic filing selection](FINANCIAL-REPLAY.md#automatic-filing-selection). A dated alias candidate routes lookup only. Validate the periodic cover, including the exchange, title and symbol in a common context, before binding the security. Match fiscal boundaries, preserve events, separately flag revisions and account for expected history pages. Limit repeat failures within a pass and protect reserved capacity under the existing ceiling.

Reproduced missing selection support and missing archive checks before repair. Source and installed wheel passed 556 each, planner 25, boundaries 16. Both archive runs reproduced only the three inherited failures. In an isolated network-denied replay the installed selector admitted a recorded control package without accession input, withheld a removed index, recovered it without repeating intact transfers, rejected a missing page and ambiguous candidates, and reproduced an unchanged manifest. A separate recorded submissions replay selected different covers at both cutoffs and withheld identity without originals. The existing substitution, interruption, permission and denial controls remain. Live acquisition is a separate requirement for R12-08. No prior control counts as live transfer.

## R12-03 evidence

Reproduced an unrecognized numeric registry and in-memory unit mismatch on private originals. Added the [second reader and statement views](FINANCIAL-REPLAY.md#original-statement-views) for automatic plans. Keep columns, rejected alternatives, unknown concepts, scope and precision. A standalone quarter is separate from cumulative comparisons. Group indices are not reconciliation credit.

Source and isolated wheel each passed 558 tests, planner 25, boundaries 16. Archive outcomes unchanged. Rechecked the installed build with the optional parser supplied locally. Network-denied original replay without the Penman engine reproduced the financial record and income locators. Verified annual, quarter and cumulative presentations, retained nil and unmapped evidence, explicit zero parsing, and withholding on a context collision using competing recorded facts. The new live sample remains separate.

## R12-04 evidence

Added the [combined capital roll](FINANCIAL-REPLAY.md#common-stock-and-paid-in-capital-presented-together) as a reversible evidence-bound treatment. Verified the signed presentation against original statement columns and retained competing note amounts. Independent capital, retained earnings, accumulated OCI, total equity and annual share movements tied exactly. Net interim movement alone cannot establish gross delivery history. Tested altered counts, removal, changed evidence, expiry and a different claim. The earlier treasury presentation reproduced its pre-adjustment gap, scoped repair, share tests and rollback separately.

Both source and installed suites passed 561 tests, planner 25 and boundaries 16. Archive outcomes unchanged. The installed private checks used original recorded filings and an explicitly identified fiscal comparative. No live coverage credit or default change.

## R12-05 evidence

Added [ordinary program replacement](FINANCIAL-REPLAY.md#conditional-earning-power-from-an-ordinary-claim) on verified combined-capital statements. Reused the one-year calculation and level residual model with explicit assumptions. Retained the separate treasury method and unsupported outcomes. No change to valuation defaults or purchase eligibility.

The installed offline control matched the prior program reserve, withholding and benchmark across all hurdles. Independently rebuilt owner earnings, book, charge, residual, shares and dated anchors. Refused partial, disputed and price-bearing inputs. Moving the method import to initialization corrected a disk access caught by the private pure-function check. Repeated both operating and treasury calculations with file opens denied during forward evaluation. Prior comparison withdrawal and restoration passed. Source and installed wheel each passed 563 tests, planner 25 and boundaries 16. Archives unchanged. This is offline evidence only.

## R12-06 evidence

[Historical close routes](FINANCIAL-REPLAY.md#switching-historical-price-sources) now share the frozen-claim check, inverse and funding calculations. The installed settlement control and structured export both replayed offline. A bundle ID cannot prove independent origins. Preserved the distinct original member IDs and checked each against retained documentary evidence. Strict pairs, opt-in single sources, switching, conflicts, duplicate origin and evidence, stale or adjusted observations, revocation and restoration passed. The financial and estimate IDs survived price withdrawal. Prior captures and imports have no live credit.

No second free automated route was verified under this assignment. [Nasdaq website terms](https://www.nasdaq.com/legal) restrict extraction for data-analysis software without consent. [Alpha Vantage](https://www.alphavantage.co/documentation/) requires a key. No downloads from either. Source and installed suites passed 566 tests each, planner 25 and boundaries 16. Archive outcomes unchanged.

## R12-07 evidence

Added the offline [single and batch study](FINANCIAL-REPLAY.md#one-ticker-or-private-queue). Persisted submitted decision IDs separately from recorded results. A retained earnings confirmation reopens the original evidence and the new annual under current permissions. The check cannot fill a missing figure. Reproduced transfer with separate issuer scopes, changed period, lost column, expiry, foreign claim, reversal and subsequent annual evidence. No new decision entry for unchanged valid scope. Recorded preliminary assistance and unknown prior manual time privately.

Source and installed suites passed 569 tests each, planner 25, boundaries 16. Archive outcomes unchanged. Installed original-statement, provider, historical approval, partial study and HTML/JSON checks passed offline. The real transfer checks use retained controls and do not satisfy the new live requirement.

## R12-08 evidence

**Filing pass and recovery.** Supervised SEC identification was supplied in memory. The process ended before a terminal receipt. Verified the original empty start, stored sources and ledger prefix. Continued the same scope in the same store with the installed 3384e8e build after verifying the earlier worker had ended. Keep the outstanding attempt charged without inferring a response. Do not use retained controls as live evidence. The comparison and independent review were still pending at this checkpoint.

At 3384e8e the full source suite and isolated 149-entry wheel each passed 569 tests. Planner 25, boundaries 16, staged replay, lint and dependency checks passed on Python 3.12.16, pytest 9.2.0 and Ruff 0.17.8. Both archive runs returned 62 passes, three inherited pagination and amendment-spacing failures and one warning. With the filings parser enabled locally, verified all 108 sensitivities, prior historical economics, prior withdrawal and restoration, matched-input replay, single versus batch, HTML/JSON and repeat parity offline. Empty and leads-only controls withheld estimates. Matched coverage did not change on prior inputs. The frozen denominator, stage shortfalls, effort and private proof remain local. No live coverage claim.

Reproduced and repaired three journal failures in tests/test_ledger_intake.py. Interrupted requests stay explicit, a reduced budget cannot increase on reopening, mismatched responses fail closed and a partial HTTP body leaves a failed transfer without logging its contents. The acquisition used the earlier verified wheel. Validate the original journal offline before relying on it. Source and isolated wheel each passed 572 tests, planner 25, boundaries 16, lint, dependency checks and staged replay passed. Both archive runs reproduced only the same three inherited failures and one warning.

The original intake journal verified under the repaired reader at 8872dbd. No denial or cap reset. Count unadmitted responses as gaps. Reproduced the original mapping conflicts, then exercised the [assisted component bridges](FINANCIAL-REPLAY.md#assisted-statement-components) and conditional replacement-cost estimate against verified originals. The experimental assumptions are off by default. Verified reversal, expiry, changed mapping rejection, lineage, subsequent filing isolation, one-ticker versus batch, repeat decision reuse, matching embedded JSON and independent forward calculations. The frozen estimate precedes separate market admission. The full private denominator remains unchanged. Missing verified covers, a bounded request ceiling, unresolved claims, event scope and unsupported presentations limit transfer. No public holdings or case results.

Source and isolated 151-entry wheel each passed 574 tests. Planner 25, boundaries 16, 108 financial sensitivities, prior economics, offline demo, replay, lint and dependency checks passed. Immutable archives on each build returned 62 passes, the three inherited failures and one warning. The installed filings extra used the existing local parser after clean-install tests. Private market receipt and separate independent review still required.

An independent pre-review of f0aefe1 found two defects. Reproduced a residual equal to the trailing investee result in the earnings attribution. Separate the after-tax change from carry and tax under the new vesting-2 estimate version. Original estimates remain immutable. Source-only installed replay returned a zero bridge residual, unchanged financial ID, earnings and anchor economics. Reproduced previously unreported selected event amendments. Verified and missing amendments now both require review. A missing or unreviewed selected event cannot pass via the other automatic treatments. Added test_selected_event_never_drops_without_review.

The repaired source and isolated wheel each passed 578 tests. Planner 25, boundaries 16, lint, dependency checks, staged replay, all 108 sensitivities and historical economics passed. Each archive run retained the same three inherited failures, 62 passes and one warning. Verified revised installed outputs against original filings. Pre-review does not close independent acceptance.

**Live proof verified against 201457b0499116f6c04f0295ae6e44aae590d1bc.** Matched the reviewed, directly retrieved historical source to the same dated common claim as the original filing evidence. Both estimate versions predate retrieval. The original comparison and explicit offline rebinding of that receipt to the revised estimate produced the same economics. Confirmed the single-origin Tier B basis, grant, request sequence, response and raw digest. Exceptional settlement pricing remains possible. No independent second origin is implied. No new collection was needed to verify the receipt.

Recomputed the signed premium, all eligible residual-growth inversions within one cent, funding needs and finite crossing bounds. With network access disabled, removing the grant restored the unpriced report without changing the financial or estimate IDs. Reinstatement restored the exact priced report. The distinct reconciliation, refusal, subsequent filing isolation and reversible decisions survived source-only replay. The private audit separates automatic, assisted and matched workloads. Coverage falls short at dated identity, reconciliation and valuation. Candidate selection does not establish a verified claim or a complete filing package. No credit for incomplete transfers, unsupported claims or earlier controls. Reported effort excludes unknown analyst time.

Repeated the milestone gate on a new isolated build. Source and installed wheel each passed 578 tests, planner 25, boundaries 16, all 108 sensitivities, historical controls, staged replay, dependency checks and lint passed. Both archive runs returned 62 passes, one warning and the three unchanged inherited failures in a3d1fcf. The clean installed replay reproduced the identical comparison proof. Offline desktop and mobile checks covered the private dashboard, single and batch reports, embedded JSON, displayed results and keyboard navigation. R12-09 requires separate independent disposition.

## R12-09 independent review

As the independent local Codex reviewer, I [accepted 27ba4c8888e745088721c42a29db6ebeb1a6b5d9](reviews/27ba4c8/README.md). I verified the attribution and event-amendment repairs, installed replay, original filing and price receipts, financial calculations, separate reconciliation, refusal, transfer, revocation, restoration and private coverage audit. Identity, reconciliation and valuation coverage remain below target. The inherited archive exceptions and R10 holds remain. No new acquisition or release is authorized.

## R13-01 Module reliability

Reviewed implementation `5fb2aaab43e4fcf8113ddaf06249d40a7ccf04f7` against `0a47961` and the accepted R12 evidence. [Module handoff](MODULE-RELIABILITY.md) records versions, commands, failures, measurement rules and rollback. Reproduced unnecessary normalization on a cache hit and a contradictory currency accepted by comparison. Preserved original financial IDs. Verified selective parser and mapping invalidation, interrupted receipt recovery, rejection of mismatches, engine-free complete and partial reads, decision reversal and later-filing isolation.

The offline, two-date source rebuild and unchanged repeat reproduced both frozen workloads. The installed projection checked evidence links and signed fiscal groups, including duplicate locators, withdrawals and exact restoration. Rechecked cent repricing, financing, duration, single versus batch and HTML versus JSON. Filing and market permissions remained separate. No new acquisition. Coverage and gaps were unchanged. Identity, reconciliation and valuation remain below target. Measurements and cases remain private.

Windows, Python 3.12.16, Ruff 0.17.8. Baseline source and clean wheel each passed 578. Candidate source and clean wheel each passed 582. Planner 25, boundary 16, sensitivities 108, historical controls, lint, dependency checks, staged comparison, demo and replay passed. Each archive run returned 62 passes, the three inherited failures in a3d1fcf and one warning. Only after clean tests, added the local filings parser to exercise original statements. Local evidence only. Issue #8 remains open.

## R13-02 Supported security types

At `5acce6a8d8d712630ef4048320da8e61fdf73d66`, verified [support and refusal boundaries](SUPPORT.md) on the installed ordinary path, retained specialist leads and deliberately incompatible copies. The earlier direct model could proceed with a contradictory listing after its input digest was recomputed. A restriction added after reconciliation could also reach a cached estimate. Reused the existing specialist and listing checks at intake to the model, cache reuse, reporting and historical close matching. Reconciled financial evidence remains available. See `test_unsupported_claim_cannot_reuse_estimate`, `test_profile_restriction_survives_accounts_to_freeze` and `test_new_restriction_precedes_cached_policy`.

The original signed loss treatment, reversals and economics reproduced. The installed two-date rebuild and repeat matched accepted coverage and preserved both successful and unsupported results. No new decisions on repeat. The reauthorized priced, unpriced and restored views and report IDs matched. Desktop and mobile offline layout, keyboard, displayed results and embedded JSON checked on both R13 builds.

Source and fresh installed wheel each passed 593 tests. Focused scope checks 43, planner 25, boundary 16, historical sensitivities 108, prior controls, lint, dependency checks, demo, staged replay, wheel and privacy inspection passed. Each archive run returned 62 passes, three unchanged failures and one warning in a3d1fcf. The failures cover incorporated-accession pagination at two cutoffs and amendment item spacing. No new data request, owner trial or cloud work. Specialist models remain deferred. Coverage shortfalls, R10 holds, independent gates and issue #8 remain open. Stop before R14.

## R14-01 Investment history

Implementation `4e06c8f9cb204e9ec087d50e150a67f7c6f14aa7` adds [offline visits and linked filing comparisons](INVESTMENT-HISTORY.md). See `test_immutable_link_integrity`, `test_later_filing_requires_same_security_and_new_information` and `test_actual_period_requires_identical_opening_vintage`. The real, installed opening reproduced the saved review with the later financial record disconnected. Reconnected the later filing on a disposable copy. Checked the prior pointer, unchanged source and financial records, decision IDs, filing locators, signed equity movements, comparable operating assumptions and contrary cash evidence. Kept parent results separate from owner forecasts. Missing later claim support prevents a later estimate and price comparison. Distinct paired forecast attribution remains unverified.

Network-denied replay recovered both IDs. Withdrawal suppressed market content without changing the forecast. Financial denial blocked access and restoration recovered the original reports. Verified amendment refusals, exact HTML and JSON data, displayed values, keyboard navigation and offline layout at 375 and 1344 pixels. Independently repriced each original hurdle within one cent. Reused the existing permitted captures without acquisition. No support expansion or economic default change.

At `7c9559f` source and clean wheel each passed 593. Candidate source and isolated wheel each passed 601. Planner 25, boundaries 16, sensitivities 108, lint, dependency check, demo, replay, transfer, provider, historical controls and privacy inspection passed. Each archive run had 62 passes, three inherited failures and one warning. The a3d1fcf exceptions involve incorporated-accession pagination at two cutoffs and amendment spacing. Existing holds and coverage gaps remain. Independent disposition belongs to R14-02. Keep #8 open.

## R14-02 Independent review

As independent reviewer I [accepted `890c1fb53b557fc5d0775a19a09a21cbe92fa72a`](reviews/890c1fb/README.md) for the [supported local scope](SUPPORT.md). I verified the conditional value, dated close, cent repricing, funding and duration, and filing-based changes on an offline installed copy. Permission withdrawal, restoration and unsupported claims behaved as documented. Distinct paired repricing remains unverified. The application suite passed. The inherited archive findings, coverage gaps and earlier gates remain open. The February 19, 2027 calendar freeze applies regardless of status. Only documented blocking fixes qualify afterward. Keep #8 open. No trial or release approval.

## Product charter reset

December 26, 2026 · [R14 baseline](https://github.com/prashsub/AccountingForValuation/commit/e5ad8ee4dc7da33d6bb7c5700ac39beaab04c361) · [Product #8](https://github.com/prashsub/AccountingForValuation/issues/8) · [Intake #9](https://github.com/prashsub/AccountingForValuation/issues/9)

The owner prioritized the full [investment workflow](../CHARTER.md) over calendar packaging. Retain R14 acceptance for its original scope. The prior freeze and release dates are historical. Move the three unstarted release tasks from R15 to R24 and begin R15 with a private intake baseline. Check the [current backlog](../BACKLOG.md) before acting on older prompts. This planning change claims no new implementation, acquisition, coverage, workspace run, review or distribution. Preserve all historical holds and explicit authorization requirements.

## R15-01 Intake baseline

Verified the planning fast-forward to `bae40c1899ec2e530712231aa4234ce4081e8971` and reproduced the installed R14 implementation at `e5ad8ee`. Before measurement, sealed the original priority queue, R12 inclusion decisions and dates, a disjoint unfamiliar development cohort and a separate evaluation sample. Development is now seen. Evaluation stays sealed for R16. No changes to the original holdout or denominators.

With network access denied, ran `python -I -m valuation.ledger_cli study --offline --config config.json --store trial` on separate empty stores with no alias hints. No valid ticker-only inversions. Missing issuer setup stopped both cohorts before discovery. On a disposable copy using the prior directory and authorized receipts, the unassisted, adjudicated and refreshed priority reports reproduced the R12 stage counts. Assistance recovered the prior indicative result with the same economics. Unfamiliar attempts still lacked setup after all available assistance. No automatic durable profile path existed. Refresh needed no new downloads or judgments. Historical analyst minutes unknown. Private records retain exact requests, exclusions, stage counts, timing, decisions, tiers and first gaps. Next test for implementation is a directory lead checked against a dated filing cover.

Windows Python 3.12. Source and isolated wheel each passed 601, boundaries 16 and planner 25. Lint, dependency, demo and replay checks passed. Both archive runs with importlib collection returned 62 passes, the three inherited a3d1fcf failures and one warning. No change to coverage gates.

## R15-02 Dated discovery

[Discovery contract](INTAKE.md#dated-discovery) uses an SEC-wide directory or retained submission leads, original covers and existing filing selection. `test_directory_cannot_promote_reused_alias_or_ambiguous_claim` and `test_interrupted_directory_is_resumable_and_missing_original_is_withheld` cover unresolved and resumed requests. On retained priority evidence without supplying a company directory, the installed plan digest matched source. Confirmed dated claim coverage matched the prepared-directory baseline. More issuer identities than supported claims were observed. Missing originals and unsupported titles remain visible. Replay of a removed index recovered the original cover and events. Disconnected later filings stayed out of the earlier selection.

Source and clean wheel 604 each, targeted checks 37, planner 25, boundaries 16, demo and replay passed. Both archives 62 passes, three inherited failures and one warning. No new live or valuation result claimed here. Next test is durable profile coverage including unresolved claims.

## R15-03 Issuer profiles

[Issuer memory](INTAKE.md#issuer-memory) adds one locked and atomically replaced private JSON file per verified issuer. `test_profiles_are_atomic_even_for_unsupported_and_concurrent_renames` and `test_migration_conflict_and_rollback_preserve_original` exercise concurrency, multiple claims, history and stale approvals. Simulated a failed write and rejected a corrupted version. On private copies the source and installed runs reached 100% valid files for verified issuers, including unsupported titles. Recorded successful, partial and withheld results twice. Migrated retained ledger profiles, rechecked evidence and date scope, rolled back and restored without changing legacy settings. Unknown aliases did not create files. No valuation or price coverage gain claimed.

Source and isolated wheel 607 each. Planner 25, boundary 16, targeted profile checks 6, lint, demo and replay passed. Archives each had 62 passes, the three inherited failures and one warning. The missing connection between intake, judgment and comparison is the next test.

## R15-04 Integrated workflow

[Installed command and assistance](INTAKE.md#installed-workflow) connect a ticker or private list and cutoff to the same discovery, issuer memory, independent financial store, explicit Penman assumptions and separate price stage. Verified retained primary evidence on copies with networking denied. Filled generated review forms with existing scoped choices. No manual record identifiers. Recreated the original financial, model and permitted comparison. Without price access the estimate remained. Restoring access recovered the report. A correction left the unrelated row and earlier report unchanged. Reproduced a later filing with its own scope.

The first full repeat reproduced the financials but changed the run ID because earlier rows referenced intermediate profile versions. `test_batch_references_published_profile_after_all_dates` reproduced the defect. After binding the published revisions, the installed full run and refresh matched, with no new facts or decisions. The full private recount retained all dated attempts. Growth, claim, reconciliation and value counts matched the assisted control. Every verified issuer had a valid profile. The extended lookback uncovered a missing earlier annual amendment, reducing complete packages. Acquisition and unresolved claim evidence remain the largest gaps. No new-company transfer claimed here.

Source and isolated wheel 610 each, planner 25, boundaries 16, sensitivities 108, lint, dependencies, historical controls, engine-free reads, transfer, price isolation and replay passed. Offline browser checks at 375 and 1344 pixels covered keyboard, visible values and embedded JSON. Both archives 62 passed, three inherited failures and one warning. Next verify live receipts and transfer under the separate R15 authorization.

## R15-05 Live intake preflight

At `a0e77b31e65a7f3da800f77757942246014f6fa3` the installed build and empty-store checks passed. A separate offline check of the retained control reproduced the settlement archive row, implied growth, cent repricing, reinvestment, funding and duration boundaries. The earlier cohort results remain unchanged. These checks cannot demonstrate new-company transfer.

Blocked at the private SEC identification prompt. No new filing or price receipt at this checkpoint. Resume after secure local entry. Inspect the running process, grant and cumulative journal before any retry. Verify the live original and price receipts for the same eligible new claim, correction, subsequent filing, justified refusal, withdrawal and offline replay. Leave the R16 evaluation sample sealed and #9 open pending R15-06.

## R15-05 Assisted financial transfer

Resumed the original empty-store acquisition after private identification. Audited the paired journal and verified discovery, directory, primary and index receipts, original digests, cutoff and scope. Successful HTTP responses did not guarantee admissible documents. The initial cohort had no supported estimates. Every verified issuer has a valid private profile, including the unsupported claims.

An actual disclosure separates fixed deferred units, net treasury movements, cash purchases and employee surrenders. The opt-in [accounting and forecast path](INTAKE.md#assisted-deferred-units-and-net-treasury-activity) keeps the original refusal and permits a scoped outlook correction after review. See `test_guidance_scope_excludes_financial_amendments` and `test_economic_claim_requires_named_review`. The installed rerun first reconciled a new claim without a forecast. A separate decision froze conditional earnings and all three price-independent anchors. Original and unrelated results were preserved. Offline checks independently recomputed annual program economics, the earnings bridge and source links, rejected component and policy mutations and checked both report layouts. No broad coverage inference.

Source and isolated wheel 613 passed each, planner 25, boundaries 16, sensitivity controls 108, lint, dependency checks and installed demo passed. Both archived runs reproduced 62 passes, one warning and three inherited failures in `a3d1fcf` covering accession pagination and amendment item spacing. The new filing journal does not satisfy the separate live price or independent acceptance gates. Keep private inputs and all case-level outputs local.

## R15-05 Live transfer and refresh

The installed implementation at `b12467391eed70d91b8bdff7ed5eed1d6ca5ba2e` reproduced the original unassisted report from the empty-store filing run. Verified a separate authorized live price receipt for the newly supported claim after freezing the estimate. No prior price substituted. The reviewed settlement source supports an indicative Tier B comparison only. Discretionary substitution cannot be ruled out. An independent decimal calculation read the original member and repriced all three hurdles within one cent, including checks on signed investment, funding, finite duration crossings and unreachable cases.

The [installed workflow](INTAKE.md#installed-workflow) preserved the original refusal, an unrelated issuer and the conditional estimate through price withdrawal. Restoring permission recovered the original comparison. A subsequent filing changed financial evidence and correctly withheld the unsupported new estimate. On copies with networking denied, every single matched its batch row. Unchanged batch and repeat had identical run IDs, zero new facts, duplicate decisions or retrievals. Rolling back the assisted decision and reinstating it reproduced the exact prior refusal and frozen estimate. Browser checks covered withdrawal, restoration, keyboard use, visible values and embedded JSON at both widths.

The private scorecards retain all attempts. The unfamiliar cohort moved from no valid inversions to a supported assisted comparison. All verified issuers have valid profiles and all reported financials reopened with provenance. Historical priority results, including the earlier comparison, were unchanged. Unapproved forms now include amendment evidence where applicable. Some initial responses failed document admission. The live manifest preserves the conflicts while the offline plan reports absent originals. The principal remaining bottlenecks are original document admission and common-claim reconciliation. Broad coverage targets remain unmet. Analyst minutes were unmeasured. Scope, timings, decisions, reports, source rights and receipts remain private.

The [implementation checks](#r15-05-assisted-financial-transfer) also passed the installed historical, quote isolation, later filing and source integrity controls. No evaluation holdout used. Independent review remains required for issue closure.

## R15-06 Independent intake review

The [independent review](reviews/876d54f/README.md) accepted assisted local intake and refresh at `876d54f160ff245145371ae935efff13899cd77b`. The installed package matched the revision. Independent checks covered dated discovery, private profiles, source and price receipts, conditional estimates, repricing, refusals, rollback, later filings, offline replay and scorecard denominators. The indicative price limitation and coverage gaps remain. Keep the evaluation sample sealed and preserve all existing holds.

## R16 planning handoff

[Issue #10](https://github.com/prashsub/AccountingForValuation/issues/10) follows the [accepted R15 intake](reviews/876d54f/README.md). Start with document admission and common-claim reconciliation. Report what each verified repair adds to the investor's usable results and the effort to refresh them. The [queue](../BACKLOG.md) preserves independent R17 eligibility and the final coverage gate. This planning update records no new financial result, permission or implementation.

## R16-01 Dated venue evidence

Reproduced the R15 installed benchmark on clean copies with source receipts only. The first runs produced no valid growth inversions. Reapplying the existing approved decisions reproduced both assisted reports. Full repeats matched the same runs without new facts, decisions or requests. Preserved original order, exclusions and two dates. Evaluation and separate holdouts remain sealed.

Reproduced a failure in `test_only_correlated_cover_claims` on the exchange names seen in actual dated covers. Added exact exchange spellings, retaining the title, context, issuer, class and later change checks. Near matches still fail. Installed affected-case reruns verified additional dated claims in both cohorts. An intervening security change correctly blocked one initially expected match. No additional reconciliations, valuations or valid inversions from this change. Original admission and common equity remain the next tests. No new human decisions and no measured analyst savings.

Source and isolated wheel 613 passed each, 25 planner tests, 16 boundaries, lint, dependencies, demo and comparison passed. Both archives reproduced 62 passes, one warning and three inherited failures. Private measurements and initial failure records retained separately.

## R16-01 Admission diagnostics

The installed ticker and list commands count one earliest unmet dependency per requested date. A rejected response used to become a generic missing document on offline replay. `test_failed_admission_reopens_only_under_current_grant` covers quarantine, changed identity, rights withdrawal and revalidation. A real wrong-period primary on a disposable copy reproduced the length conflict twice offline without admission. Full assisted reruns retained all prior financial, estimate and comparison IDs. This diagnostic repair adds no reconciliations, valuations or inversions. Admission remains the largest measured loss. Human effort by cause is unknown.

Source and isolated install each passed 617 tests, plus 25 planner and 16 boundary checks. Both review runs retained the three known historical failures, 62 passes and one warning. Original cohort measurements and rejection evidence remain private.

## R16-01 First stops and historical shares

The original-only replays, venue correction at `e364081` and quarantine at `be92430` identified admission as the largest remaining loss. Earlier discarded response bodies cannot establish why an individual document failed. Reopen only with an authorized receipt, original index and exact cover. Unknown analyst time stays unknown. No credit for an HTTP success alone.

Reproduced the employee-plan cash-field failure in the prior install. Independent financial review supported a new opt-in, historical-only share test. `test_shared_word_requires_each_nested_transform` covers the parser boundary. Original filings confirmed the exact annual issuance, unchanged treasury cost, comparative precision, interim net changes and complete equity rolls. Additional checks rejected wrong units, nil and ambiguous text. The installed repair advanced a previously partial claim through reconciliation. A later financing still prevents a forecast. No additional valuations or valid inversions. Withdrawal restored the partial result, reinstatement reproduced the full reconciliation and earlier results were unchanged. Unresolved allocations, distributions, amendments and other share movements remain withheld.

Source and isolated wheel each passed 621 tests, 25 planner and 16 boundary checks passed. Desktop and mobile reports passed on approval, withdrawal and reinstatement. Both archives retained 62 passes, three inherited failures and one warning. Preserve all holds. The private scorecards include each dated first stop and the next evidence needed.

## R16-02 Reusable confirmation

The installed accounts form can bound the existing retained-credit confirmation over an explicit review interval. All economic treatments stay dated. Issuer reviews record the original and resulting accounting state and link the signed rationale, exclusions, evidence, review, invalidation and rollback. `test_only_retained_credit_confirmation_may_extend_from_form` and `test_effect_record_separates_review_from_resolved_accounting` protect the distinction.

Independent issuer forms confirmed the annual credit in distinct filings. An incompatible presentation reopened review. Disabling each form and rolling back its profile restored the earlier results. Reinstatement matched the approved run. A later annual filing revalidated against the original credit with no new decision and left the earlier row unchanged. This confirms one component only, with no additional reconciliations, estimates or growth outcomes. The [intake guide](INTAKE.md#reusing-an-accounting-check) classifies the interventions. No analyst minutes or savings inferred from runtime.

Source and isolated install each passed 623 tests, plus 25 planner and 16 boundary checks. Wheel and checkout modules matched. Both archives retained 62 passes, three inherited failures and one warning. Freeze before evaluation. Keep separate holdouts and coverage gates intact.

## R16-03 Frozen coverage checkpoint

Frozen implementation `c47625378d4254e40a1a7940f0c105d9f68f2127`. The private freeze records the installed wheel, rule and assumption policy, exclusions, scope seal and protocol. The preserved priority and development runs produced no automatic growth inversions. Assistance recovered the previous indicative comparisons without adding a new inversion. Confirmed one additional historical reconciliation. Dated claim, reconciliation and valuation coverage remain below charter requirements. No inference from empty price denominators.

Both cohorts started with fresh stores and authorized source receipts. Verified original cutoffs, exact membership and issuer order within each cutoff. The initial priority scorer assumed a date-first layout. A separate check verified both orderings against the frozen inputs and distinguished prior approvals from new work. Neither the original scorer nor the observed results were replaced. Unchanged refresh reproduced the same runs without new decisions, financial derivations, downloads or unexplained failures. Removing the price grant removed comparisons only. Restoring it recovered the original runs. All priced hurdles matched the source and repriced within one cent. The desktop and narrow browser checks, isolated console, sensitivity controls and historical replay passed. Human minutes remain unknown.

**Blocked on original evidence.** Live identification has not yet produced a new request journal. The discarded responses from earlier captures cannot establish which validation rule failed. Preserve the blind sample and the separate holdout. Verify the scoped journal and remaining budget first. Revalidate missing originals against index, cover, period and amendment evidence on new copies. If any rule changes, freeze a new revision before opening the reserved cohort. Preserve its first attempt and independently verify its assisted and refresh outcomes. Keep [#10](https://github.com/prashsub/AccountingForValuation/issues/10) and R16-04 open. All earlier holds continue.

R17 has a separate assignment. It can use the installed filing, profile and report contracts without waiting for the coverage gate. Keep private inputs outside that work and preserve the current versioned records and control results.

The [interim independent review](reviews/c476253/README.md) supports the bounded repairs and withholds coverage acceptance. The separate reviewer checked the corrected recount, all five passes for each measured cohort and every successful inverse. The planner and 18 focused installed tests passed.

## R16-03 Interrupted acquisition

Live identification succeeded after the frozen checkpoint. The collector exited during an outstanding request. Verified the saved responses against the original grant, journal, timestamps, hashes, indexes and covers. The unanswered attempt remains charged. It provides no evidence. The cumulative ceiling and evaluation reserve remain unchanged.

The installed offline run recovered additional annual observations at both cutoffs. A separate historical check reconciled parent earnings, noncontrolling interests, share movements, equity and financing. Using compensation expense in place of the credit to additional paid-in capital would break the roll. No financial rule changed. The missing documents still block the same dates. No additional complete claims, valuations or valid growth results. Existing approvals were reused and analyst minutes remain unknown.

The [independent recovery review](reviews/b4b523d/README.md) checked the source lineage, earlier cutoff refusals, unchanged refresh, price withdrawal and restoration, and prior repricing within one cent. It identified a possible extra retry on a temporary service error. The revised procedure limits the interrupted document to a single recovery attempt. Offline checks covered temporary errors, access denials, transport failure, cap exhaustion and separate document admission. The retry test does not establish a new live receipt.

Source and clean wheel each passed 623 tests, plus 25 planner and 16 boundary checks. All five development passes matched the corresponding desktop and mobile reports. Both archives retained 62 passes, three inherited failures and one warning.

**Remaining gate.** Resume only through the bounded recovery process with fresh in-memory identification. Preserve the original journal and verify subsequent receipts and admission decisions separately. The blind first run, assisted review and refresh remain outstanding. Keep R16-04 and [#10](https://github.com/prashsub/AccountingForValuation/issues/10) open. The separate holdout and earlier restrictions remain in force.

## R16-03 Completed measurement

No automatic inversion was supported. Assistance retained the previous indicative comparisons. The first blind run supported no valuation. Coverage remains below the charter thresholds. The private scorecards retain every attempted security date, unique issuers, exclusions, first stops, price quality, intervention counts and separate timings. Analyst minutes remain unknown.

**Frozen measurement.** Verified the original wheel at `c47625378d4254e40a1a7940f0c105d9f68f2127`, policy, dated membership, journal prefix and grants. Recovery retained the interrupted charge, validated each saved response and repeated admission offline. The installed application then ran on the reserved sample in an empty evidence store under the same cumulative ceiling. No new price acquisition. Preserved the first result and quarantined originals. Scoped review found no support for additional approvals. The separate holdout remains sealed.

**Replay.** Rebuilding the original report from frozen inputs reproduced the HTML and JSON byte for byte. Fresh offline discovery reports a missing original where live retrieval had reached its reserved limit. The diagnostics differ for that reason. Financial identifiers and first stops match. The assisted refresh reused decisions and financial records without new requests. Withdrawing the price grant on supported cases removed comparisons only. Restoration recovered the original runs. Independent calculations using the retained archive matched all supported hurdles within one cent. There is no price denominator where no valuation exists.

**Post-freeze repair.** `fcd0c5418d56fc0ac082c1fd654753fd2fa38ea5` addresses development and benchmark evidence. `test_primary_cover_equivalent_period_displays` failed before the change and passed after it. The reader recognizes the historical DEI namespace and equivalent English month case and day padding. Period, issuer, form and document checks still apply. On matched evidence more originals passed, revealing unresolved ownership and normalization questions. No additional reconciliation, forecast or growth inversion. The separate rerun of the evaluation cohort is a seen diagnostic. Any new generalization claim requires fresh reserved evidence.

**Reproduction.** Use the [installed workflow](INTAKE.md#installed-workflow) with the filings extra on disposable private copies. The first diagnostic install lacked that extra and failed extraction. It is excluded from the matched comparison. The frozen and repaired builds respectively passed 623 and 626 tests in each source and isolated wheel run. Also passed 25 planner tests, 16 boundary tests, lint, dependency and module checks, historical replay and 108 sensitivity controls. Both archive runs retained 62 passes, three inherited failures and one warning. The accession partition and amendment spacing holds continue. Desktop and mobile checks compare visible values, issues and embedded JSON.

**Remaining work.** Rank outstanding original gaps separately from annual-only cases. Where no interim is available by the cutoff, the current five-period bridge still requires both interim slots. An annual-only path needs independent accounting review. Verify competing share denominators and compensation contexts, allocations, subsequent issuance and amendments against the original disclosures. Keep any unexplained member length difference quarantined. No new grant is implied. Preserve existing holds and all private evidence.

## R16-04 Independent coverage decision

The [independent reviewer](reviews/fcd0c54/README.md) verified the frozen measurement and the parser repair at `fcd0c5418d56fc0ac082c1fd654753fd2fa38ea5`. Coverage acceptance is withheld. Priority and evaluation miss the dated identity target. All cohorts miss common-claim reconciliation and valuation targets. Keep [#10](https://github.com/prashsub/AccountingForValuation/issues/10) open. Preserve the original denominators and refusals. Resume with verified original evidence and disclosure-level reconciliation, then repeat the benchmark and request independent review. R17 remains a separate assignment.

## R17 planning handoff

The [R16 independent decision](reviews/fcd0c54/README.md) verifies the measurement and withholds coverage acceptance. [Issue #10](https://github.com/prashsub/AccountingForValuation/issues/10) stays open. [Issue #11](https://github.com/prashsub/AccountingForValuation/issues/11) targets reusable financials, a private intake inventory and independent method selection under the [R17 criteria](../ACCEPTANCE.md#r17-financial-platform). First-time assistance is acceptable. Preserve the original approval policy, blind measurement and coverage targets. This handoff records planning only.

## R17-01 Independent financial reads

`ddb30999e461142ef02888cb40d7588a0ae1c49e` adds the [reader and contract](ADR-014.md). The [installed path](INTAKE.md#installed-workflow) supplies the pinned run. The private inventory reconciled the original order, exclusions, unique verified issuers, attempts, first stops and growth numerator to the unchanged benchmark. Partial, complete and unattempted requests stay distinct. No new grant, forecast approval or coverage credit is implied.

The installed reader executed offline with provider, parser and engine imports denied. The complete store remained byte-identical. Reconstructed onboarding on original-only copies created profiles automatically. A retained credit revalidated on a different annual filing without repeating approval. An incompatible credit reopened review. Reversal, reinstatement and the earlier report matched. Analyst minutes remain unknown. A separate acquisition ceiling and empty journal were reserved privately. Existing evidence sufficed.

Source and isolated install each passed 631 tests, planner 25 and boundary 16. The archive retained 62 passes, three inherited failures and one warning on both paths. Sensitivities, historical controls, both browser widths, JSON agreement, keyboard navigation and replay passed. Preserve R16-04 and #10.

## R17-02 Installed method selection

[Method selection](ADR-014.md#select-one-method-or-compare-both) uses the same verified financial ID for the approved Penman path and explicit capitalization. See `test_selected_reference_requires_no_valuation_or_parser_imports` and `test_unknown_version_does_not_replace_other_method`. The installed reference ran without network, parser, legacy estimates, comparisons or Penman imports. Independent arithmetic matched. Rebuilding the prior forward result matched exactly. Changing the rate, withholding one policy, selecting an unsupported version and removing and restoring permissions isolated the affected results. Original hashes held. No repeat entry, acquisition, financial rewrite or additional Penman credit.

Source and isolated wheel each passed 640 tests, planner 25, boundary 16. Both archive runs retained the same three inherited failures, 62 passes and one warning. All 108 sensitivities and historical controls matched. Installed single and batch commands, immutable replay, desktop and mobile HTML, keyboard and JSON checks passed. Independent review remains a separate gate.

## R17-03 Independent reuse review

The [independent decision](reviews/0c1f922/README.md) accepts R17-01 through R17-03 on `0c1f922f6a086cfc55b9b6350bda44c9b0d82d0a` and its matched clean wheel. Original requests and alias spellings, security dates, exclusions and prior measurements reconcile. The reviewer verified financial lineage, isolated cold and cached methods, independent arithmetic, permissions, refresh, historical controls and reporting. A second offline installation with filing support reproduced all profile and reversal checks. Every requested row and available period opened at both browser widths.

Python 3.12.16, pytest 9.2.0, pip 26.3 and Ruff 0.17.8. Source and wheel each passed 640 tests. Planner 25, boundary 16 and all 108 sensitivity checks passed. The immutable archives retained 62 passes, three inherited failures and one warning per run. R16-04, #10 and earlier holds remain open. No new acquisition, coverage claim or policy approval. Close [#11](https://github.com/prashsub/AccountingForValuation/issues/11) only after remote verification. Stop before R18.

## R18 planning handoff

[Issue #12](https://github.com/prashsub/AccountingForValuation/issues/12) builds on the [accepted R17 financial platform](reviews/0c1f922/README.md). The [R18 checks](../ACCEPTANCE.md#r18-penman-validation) separate a same-snapshot method reconciliation from two distinct historical Penman reviews. [Issue #10](https://github.com/prashsub/AccountingForValuation/issues/10) retains statement completeness measurement and coverage recovery. R16-04 remains blocked. This planning change records no new financial result, approval, acquisition or workspace activity.

## R18-01 Method reconciliation

The [installed audit](METHOD-AUDIT.md) rebuilt both approved-scope outputs from the original financial ID. Matched earnings controls agreed. Ordered components, interactions, timing, cent rounding and the separately measured remainder reconcile. The recorded-compensation reversal and restoration, competing tax evidence, financing exclusion, price withdrawal and original refusal all reproduced. The policy diagnostic confers no approvals. See `test_mismatched_financial_ids_cannot_bridge` and `test_no_approval_from_standard_policy_check`.

Baseline 640 application and 25 planner passes. Source and clean wheel each passed 643 application tests, boundary 16, planner 25 and all 108 sensitivities. Historical economics, private single and full inventory replay, desktop and narrow browser checks and embedded data matched. Both archive runs retained 62 passes, three inherited failures and one warning. No new acquisition. Separate paired and independent checks remain.

## R18-02 Dated Penman reviews

[Two installed reconstructions](INVESTMENT-HISTORY.md#two-dated-assisted-reviews) reuse the catalog, original dated forecasts and method bindings. Both froze before price access. Six hurdle comparisons repriced within one cent. Forecast variance, anchor attribution and price movement are separate. Source corroboration supports conditional common-proxy research only. One primary remains unavailable. An explicit judgment binds its filing row to the interim and later proxy, with separate delivery and cover sensitivities. Removing the judgment withheld the pair. The original intake and later financing refusal stand. No eligibility, coverage or policy change.

See `test_intervening_governance_item_needs_separate_evidence`, `test_only_trailing_host_script_path_can_rotate` and `test_spaced_corporate_actions_require_review`. Source and isolated wheel each passed 648 tests, planner 25 and boundary 16. Historical controls and 108 sensitivity values matched. Both review archives retained 62 passes, three inherited failures and one warning. Offline withdrawal, restoration, fresh replay, HTML and JSON, keyboard and both browser widths checked. No acquisition. Independent financial acceptance remains separate.

## R18-03 Independent financial review

The [fresh independent review](reviews/c24819e/README.md) accepted `c24819eea84bfe7990a9704c834a359c4b759aff` and its exact installed wheel for conditional local research. Both methods, the ordered reconciliation, judgment reversal, distinct dated freezes, six inverse checks, history, funding, duration, refusal and permission changes reproduced. Network-denied replay matched both file formats byte for byte. With one unmatched session the unaffected date remained available and the market change was withheld.

The executable checkpoint passed 648 tests each on source and wheel, 25 planner tests, 16 boundary cases, 108 sensitivity controls and offline desktop and narrow browser checks. The separate archive still has 62 passes, three inherited failures and one warning on each path. The missing governance primary requires source review if obtained. No new collection or coverage credit. R16-04, #10 and unrelated holds stay open. Close #12 only after verifying the remote review record.

## Local foundation hold

December 27, 2026 · Owner direction after [R18](reviews/c24819e/README.md) at `1754149`. Hold R19 and all successors. R18 demonstrated conditional method reconciliation and two dated assessments. The [coverage review](reviews/fcd0c54/README.md) remains withheld. Return to [ordinary ticker recovery](../ACCEPTANCE.md#local-valuation-recovery) under #10 and retain all prior gates.

A structural check of `ledger_transform.reconcile_periods` at this revision supplied mapped sales, assets and book equity without liabilities. The reported fields survived, but the period returned no standardized values and only a generic judgment for that balance failure. Removing book equity from the check allowed sales through. This isolates a diagnostic problem. Its prevalence in real filings requires private replay. No financial result or benchmark count changes here.

The [offline diagnostic](INTAKE.md#offline-field-availability-diagnostic) and its five structural tests provide a starting point for R16-05. They do not complete the private baseline, establish causality or change production accounting. Run the planner and check that R16-05 is the next automatic task.

Resume R19-01 only after R16-04 independently accepts the unchanged charter scorecard and the owner explicitly lifts the hold. No acquisition, workspace or release authority is implied.

## R16-05 Ticker diagnosis

Reproduced the pinned priority and development runs, including the pre-assistance, assisted and refresh IDs, with the installed ticker application and source-only stores. A separate single-ticker call matched its batch row. Preserved the first blind record and cumulative journal. The [versioned core audit](INTAKE.md#core-statement-measurement) compares the displayed lines with re-extracted original evidence. Private traces retain exclusions, exact failures, unreached stages, source requirements, effort and intervention history. Analyst minutes remain unknown.

The admission queue includes missing originals and annual-only cases. Missing liabilities also suppress independent sales. An additional parent-income contradiction can survive isolation of the balance check. Test independent line recovery while withholding unsupported ownership and forecasts. The original diagnostic and `test_each_statement_needs_every_required_period_and_field` distinguish these losses from complete statements.

Source and isolated wheel each passed 648 application and 10 diagnostic tests. The planner passed 25 tests, the installed boundary passed 16 and 108 sensitivity controls matched. Both immutable archive checks reproduced 62 passes, three known failures and one warning. No new requests or blind claims. Keep #10 and R16-04 open.

## R16-06 Historical statement recovery

Independently reviewed opt-in accounting policy. [Scoped recovery](INTAKE.md#scoped-recovery-on-original-filings) preserves verified sales when balance inputs are missing, surfaces separate allocation contradictions and checks a unique common class alongside debt. Selected precision judgments keep the alternatives and reopen on a changed pattern. A separate historical bridge ties recast openings, individual equity components, share and cash movements, comparative earnings and EPS. The balance date limits this proof. No annual-only authorization or new forecast policy.

Installed tests used the original priority and development requests offline. The shared line treatment transferred, a changed filing reopened, a missing award decision failed, and reversal and reinstatement recovered the expected outputs. The historical bridge advanced previously blocked claims. Its transfer to a second issuer remains unproven. Independent review of the coverage gate is still required. Keep private case counts, evidence and effort with the operator.

Source and isolated wheel each passed 656 application tests, including `test_recast_requires_disclosed_conversion_and_bound_opening` and `test_historical_confirmation_cannot_grant_an_anchor`, plus 10 diagnostic tests. Planner 25 and installed boundary 16 passed. The 108 sensitivity checks and earlier economic controls matched. Browser checks passed at both widths. The immutable source and wheel archives each returned 62 passes, three inherited failures in the page-partition and spaced-amendment cases, and one warning.

## R16-07 Dated valuation evidence

**Ordinary ticker path verified at 997fa84.** The [optional post-record comparison](INTAKE.md#optional-post-record-comparison) reached a previously unsuccessful date through the installed application. Independent review approved only the explicit conditional case. Original financial and event sources, observed timing, cash program, cover precision and payment terms were checked before price. The supplemental exhibit receipt is separately journaled. Existing budgets and price reserves are unchanged.

An independent reconstruction matched the common claim, annual and interim bridge, settlement, capital charges, event timing and frozen values. A permitted existing Tier B observation then supported the inverse. Independent payout repricing at all three hurdles matched within one cent. The separate review checked the stresses, duration crossings and funding. Accounting retention precedes the discretionary program and commitments. The cash comparison includes them. Actual cutoff ownership, precise ex-date and exchange corroboration remain unverified. No wider treatment or purchase eligibility follows.

Withdrawal and reinstatement of the election and quote produced the expected reports with unchanged accounting. Changed declarations, source substitutions and incompatible price terms failed closed. Desktop and mobile offline checks covered the unpriced, frozen, priced, withdrawn and restored views and their embedded JSON. Source and isolated wheel each passed 671 application tests and 11 diagnostic tests. Planner 25, installed boundary 16 and 108 sensitivity controls passed. Each archive run returned 62 passes, the three inherited page-partition and amendment-spacing failures and one warning. No changes to the archives.

The private scorecard compares pinned and current first, assisted and refresh runs. The new result requires assistance. There was no loss of earlier priced results. The default review IDs and frozen blind evidence remain unchanged. No new blind claim. Analyst minutes remain unknown. Filing admission is still the largest loss. Obtain permitted missing originals and revalidate each statement. Review later financing, share activity, changed distributions and awards before extending this treatment. Keep R16-04 blocked and #10 open. The platform hold continues.

### Earlier reporting-date checkpoint

At cbfa385 the dated comparison remained blocked. The installed ticker path now has a separately reconciled ordinary claim across both dates. The follow-up compares extracted axes in their persisted JSON representation, preserves actual dimensions and includes supported productive purchases in the oldest period. The component version changes so an old absence cannot masquerade as a current result. See `test_original_and_stored_axes_are_compared_in_their_persisted_form`.

The [installed reporting-date sensitivity](INTAKE.md#optional-statement-date-sensitivity) makes the independent arithmetic from 3cfd1ad reproducible through ticker research. Its private election binds the statement, period, assumptions and cutoff. It checks quarterly declarations against both the current interim and prior fourth quarter. A changed dividend pattern blocks repetition. It freezes a report before any price step. `test_period_check_is_not_a_quote_target` verifies the refusal boundary.

Independent original-table arithmetic matched the installed earnings bridge, funding comparison, stress cases and all three capital charges, level and expiry anchors. Withdrawing the election removed the sensitivity, an edited assumption was rejected and reinstatement restored the run. Default results remain separate. No new cutoff anchor or valid priced inversion. A previously supported control still reprices and cannot satisfy the new-result requirement.

Resume with the indexed earnings release exhibit or equivalent dated original distribution terms, ex-session and share activity after the quarter. Reconcile the known intervening buyback and any award movements or obtain independent approval of a bounded proxy. Later financing, investments and compensation require separate review. The retained primary alone does not establish entitlement. The cumulative journal leaves only a price reserve. New filings require additional authorized headroom and process-only identification. Preserve all prior debits and stop on any access denial. Freeze independently reviewed economics before matching any price. Recheck the unchanged scorecard, privacy and three hurdle inversions before claiming progress toward #10. R16-04 remains blocked and the later platform hold remains in force.

Source and isolated wheel each passed 661 application and 11 diagnostic tests. Planner 25, installed boundary 16 and 108 sensitivity checks passed. Both review archives returned 62 passes, the same three inherited failures and one warning. Both ticker cutoffs matched the installed CLI and embedded JSON at desktop and mobile widths. The original priced controls repriced within one cent at all three hurdles. Network-denied refresh reused the same runs without repeated decisions. Removing and restoring quote rights preserved accounting and forecasts. The private handoff retains the original blind aggregates separately from the seen cohort comparisons, timings, evidence and failure counts. No new blind claim or new requests.

## Portfolio recovery plan

December 28, 2026 · The [R16-07 checkpoint](#r16-07-dated-valuation-evidence) at `e30bb70` established a new conditional result. Missing originals remain the largest loss. The historical bridge still needs transfer evidence. Under #10, [R16-08 through R16-11](../ACCEPTANCE.md#portfolio-coverage-recovery) prioritize dated acquisition, statement completeness, reusable accounting decisions and an installed portfolio run. Measure analyst effort separately from runtime. The optional interpretation study grants no authority or coverage credit.

Planning only. R16-04 remains blocked for independent review of the unchanged charter. R19 and successors stay on hold pending both acceptance and explicit owner direction. Keep #8 and #10 open. No live requests, model calls or financial changes follow from this plan.

## R16-08 Dated evidence recovery

Started from `1b59d7d`. Preserved the prior inputs, decisions, queue, exclusions, code, measurement definitions and journal digests. Replayed both working cohorts before changes. Blind results remain historical only. No new holdout evaluation.

- `valuation/evidence_manifest.py` persists cutoff-specific dependencies, status, original IDs, observations and marginal request costs. A verified listing must precede package recovery. Attachment and ownership leads require separate review.
- `valuation/ledger_transport.py` binds one explicitly authorized successor to the existing journals. Tested registration replay, stale and concurrent writers, interruption, cap, reserve, denial and inconsistent records before use. See [private operation](INTAKE.md#dated-evidence-and-bounded-renewals).
- Checked retained originals before using the bounded batch. Matched every debit to the pinned scope, response and retained bytes. Kept the price reserve. No retries or access stops. Isolated rejected downloads from admitted originals. Rechecked an explicitly transformed calendar date and counted intact trailing extension comments against the index. Corrupt and ambiguous variants stay blocked.
- The installed offline path linked new originals to persisted observations. A second pass reproduced the run, inventory digest and observation IDs with reads and hits only. The earlier store and debit histories remain intact. Private proof retains the exact usage, document IDs, original bytes and dated outcomes. No inference of accounting or model coverage from a download.

Baseline 671 source and installed tests each. Final 682 each, planner 25, boundaries 16, diagnostics 11, installed examples and 108 sensitivity values passed. Archived checks separately returned 62 passes, one warning and the same three inherited failures per environment (two page partitions and one spaced amendment). No change to financial assumptions, authorization for future batches or independent gates. Continue with R16-09 using the same dates and core definition.

## R16-09 Dated statements and claims

Replayed the installed priority and development lists separately. Ran `tools/diagnose_ticker.py --verify-core` across the original passes with unchanged statement definitions, periods and denominators. Kept excluded requests visible. No use of the sealed or historical blind cases for rule discovery.

* Repaired an irregular oldest period after inspecting the original transition disclosure. A full annual span in three independent statement roles supports separate reported lines. The transition remains a judgment issue. Removal of any one of the three concepts refuses the reconstruction. A second installed pass no longer retries a known invalid span.
* Added private checks of parent and minority amounts, income allocation, capital and share movements, awards, cash versus accruals and financing. See [interpretation and limitations](INTAKE.md#investigating-a-failed-claim). Missing inputs stay visible with the mapping and source keys. An original with an unexplained balance difference still fails. A redeemable claim is not a liability plug.
* Reused the scoped precision review on additional dated originals. Rechecked conflicting points at their reported precision against the same concepts, units, fiscal spans and consolidated contexts. Recovered complete statements without granting new ownership, timing or forecast clearance.
* Found a reader discrepancy during full replay. A model with a separately bound judgment was accepted by the report but rejected by the diagnostic reader. Both now require the same exact parent set, original decision and statement binding. The independent inventory still checks policy and date. No price or estimate changed.

Keep the private first-stop traces, activity and pilot comparisons separate from the eventual R16-11 scorecard. No annual-only policy, classification default or account eligibility changed.

Final source and clean installed suites 683 each. Planner 25, boundaries 16, diagnostics 14, examples and 108 sensitivity values passed. Separate archives 62 passed, one warning and the same three inherited failures in each environment. Rechecked both private pilots and the corrected estimate link against that wheel.

## R16-10 Reversible statement review

Independent financial review examined the original face presentations before adoption. Approved narrow historical identities only. [Statement elections](INTAKE.md#reviewed-historical-lines) reuse existing observations, approvals, immutable profiles and rollback. The election ID binds scope, basis, rationale, exception and invalidation conditions. The attached confirmation retains exact point keys, mapping and impact. No industry override, materiality tolerance, automatic allocation or forecast election.

The installed trial transferred the exact temporary-interest equation to a second issuer while withholding an unreported parent. Applied and replayed two eligible decisions with zero repeat interventions. Rejected unsupported near misses. A different venue prevented transfer. Changed mappings for the same security reopened review. Reversing both form and profile reproduced the original run and restoring them reproduced the assisted run. No live requests. Human review minutes were not instrumented and remain unknown. The private trial records processing time separately. Wider dated applications and refusals are scored at R16-11.

Source and clean wheel 685 each, planner 25, boundaries 16, diagnostics 14. Examples and 108 sensitivity values matched. Separate archives 62 passes, three unchanged inherited failures and one warning in each environment. Original data, independent policy notes and case results remain private.

## R16-11 Installed portfolio gate

**Blocked at application revision `555e852`.** Valid inversions were unchanged versus the pinned baseline, including zero without assistance. Assisted financial coverage improved across each core statement. Neither working cohort meets the coverage gate. Original blind measurements remain frozen. The sealed holdout was not used. Dated financial results, the full charter scorecard, matched controls, interventions and original evidence are private.

The installed opt-in reviews independently passed historical classification checks. No new estimate became defensible. Prior forecasts and indicators were identical. Checked original price archive, unique settlement lines, security, rights, actions, entitlement and session. Tier B remains indicative because fallback cannot independently be excluded. Payout-route repricing at 8%, 10% and 12% was within one cent. Checked funding and finite duration separately. Accounting retention cannot demonstrate cash capacity or sustainable returns.

Both lists preserved order, exclusions and attempted dates. Unchanged offline refresh reused every valid decision with no new approvals, recalculation or downloads. Withdrawing price rights removed comparisons and retained accounting and forecasts. Restoration reproduced assisted runs. Five report states per cohort passed desktop and narrow browser checks including embedded JSON. Pilot rollback and later evidence controls passed. Human review minutes are unknown. See R16-10 for the identical wheel, tests and three inherited archive failures.

**Resume conditions.** The largest first stop is normalization. Check separate issuance, retirement, compensation and distributions against original equity columns. Reconcile opening and closing shares, permanent and redeemable interests and common earnings before allowing a model. Preserve unresolved issued-versus-outstanding conflicts. Verify class and event changes and applicable original filing series. Annual-only histories cannot meet the existing five-slot requirement without independent policy review. The remaining ranked package has no matched interims and cannot clear that requirement. No additional collection initiated. For already reconciled histories verify dated financing, dilution, changed payouts and employee awards, then independently reconstruct any new forward case before admitting price. Rerun the same installed cohort and original-source checks against both thresholds. Keep R16-04 and the coverage issues open. No later work authorized.

## Common share recovery plan

December 28, 2026 · Planning after the [R16-11 checkpoint](#r16-11-installed-portfolio-gate) at `68ca60e`. Under #10, [R16-12 through R16-16](../ACCEPTANCE.md#common-share-recovery) address normalization, common ownership and dated eligibility. The private inventory covers every request while the original ordinary benchmark and R16-11 gate keep their definitions. The [desktop investigation study](../ACCEPTANCE.md#optional-interpretation-study) has no financial decision authority and cannot block independent accounting work.

The [coverage expansion sequence](../ROADMAP.md#coverage-expansion) follows demonstrated transfer. The wider cohorts are future work. Preserve the R16-04 review and R19 hold, all source restrictions and prior evidence. No acquisition, model access, spending or deployment follows from this plan.

## R16-12 Private recovery matrix

Replayed the installed baseline from the planning revision on separate copies of both seen cohorts. Run, financial records, decisions, frozen assumptions, reports and matches reproduced without writes to either archive. The installed diagnostic with `--verify-core --matrix` retained every request in order, including specialist routes. Both core objects matched the earlier verified audits exactly. Checked each signed comparison against its operands. The private evidence pairs original locators and equation gaps with the next test, decision owner, outstanding dependencies and distinct request cost. The private scorecard separates run time, timed investigation sessions, new interventions and reuse. Historical human minutes remain unknown.

Verified 689 tests each from source and the isolated wheel, 25 planner tests, 16 package boundary tests, 14 diagnostic checks, both installed examples and 108 sensitivity comparisons. The archived checks again passed 62 with one warning and the same three inherited failures in a3d1fcf (page partition at two dates and amendment spacing). The new inventory does not change financial decisions or resolve those failures. Keep the original blind measurement and R16-11 hold. Common ownership, cutoff evidence and the optional investigation study have separate gates.

## R16-13 Reported column controls

Added read-only equity movement diagnostics to the private recovery matrix. `test_column_specific_signs_and_unrecognized_movements` and `test_aggregate_and_parts_cannot_be_added_twice` cover treasury versus common counts, signed monetary columns, gaps and overlapping periods. The original document check now recognizes another indexed exhibit envelope in `test_indexed_exhibit_delivery_script_inside_sec_envelope`. The only tolerated length change remains a single empty delivery script of the exact excess size. Original bytes, grants, filing dates and member checks stay in force.

Independent review reproduced printed column totals across different issuers. A signed column tie cannot explain the split between cash and equity or establish the rights of a particular class. Keep R16-13 blocked. Resume with dated class conversions and settlement records, award and withholding accruals, minority distributions and a complete declaration-to-payment bridge. Require new independently verified common ownership, transfer to another issuer, rejection, withdrawal, restoration and later filing revalidation before promotion. No new profile, financial policy or approval was applied.

For R16-13, 692 tests passed from source and again from an isolated wheel. The planner suite passed 25, boundary suite 16 and diagnostics 14. All 108 sensitivity checks matched. Archived controls reproduced 62 passes, one warning and the same three a3d1fcf failures in both environments. No earlier refusal or acceptance gate changed.

## R16-14 Interpretation study boundary

Blocked before exposing a disclosure or generating a suggestion. The available desktop session already knows the review context and has operational tools. A fresh conversation alone would not demonstrate command, tool and network isolation. An independent financial check after seeing the evidence also cannot substitute for a matched unaided baseline.

Reserved a private design sample of seen exceptions, including ambiguous and insufficient evidence. No investigator received it. Citation accuracy, unsupported conclusions, missed conflicts, false approvals, abstentions, net recoveries, attack resistance and time differences are unmeasured. Stop the study until an enforceably isolated, excerpt-only investigator and independent matched reviewers are available. Freeze an uncontaminated assignment before collecting answers. No model dependency or approval path was introduced.

## R16-15 Cutoff eligibility review

Rechecked the reconciled histories using the installed wheel at `5cea5e7`. Existing conditional research cases retained their frozen assumptions and earlier independent reviews. The additional indexed event evidence was checked outside the frozen runs. Independent policy review withheld further estimates. Conversion terms do not establish net dilution or actual financing. A rounded cover and declared payment cannot establish gross purchases, intervening awards or distribution entitlement. A completed acquisition and guidance cannot establish replacement awards or the post-close earnings and funding bridge. The private evidence register lists the affected originals and outstanding tests. No new forecast, price approval or policy change.

The ordinary installed single and batch paths reproduced the earlier controls and material refusals. The changed distribution case remained withheld. Removing the rights election withdrew its estimate. Reinstating it restored the earlier run. Removing price permission preserved statements and estimates and removed comparisons. Offline refresh returned the same report with no new interventions. Independent accounting and return checks reproduced the conditional inversions at all three hurdles within one cent, including funding and persistence checks. Desktop and narrow browser checks passed for the single, batch, price withdrawal, restoration and rights withdrawal reports against embedded JSON.

This completes the eligibility investigation only. R16-16 still requires R16-13. R16-11 remains below its thresholds. No fresh blind trial, platform acceptance or issue closure.

## R16-13 Class-level checks

The installed recovery matrix now tests each class against independently reported shares, keeps qualified extension names separate and detects when the common equity column follows issued units despite an outstanding label. See `test_ignore_equity_column_and_eps_denominators_as_class_totals` and `test_missing_class_or_treasury_is_not_an_observed_zero`. Rebuilt a disclosed conversion, quarterly issuances, permanent and minority equity movements and award activity from the original tables. Verified distinct treasury presentations across filings. A combined change in shares alone cannot explain conversion, forfeiture or cash settlement. The compensation credits still lack a complete settlement and expense explanation. R16-13 stays blocked on the [full common-claim proof](#r16-13-reported-column-controls).

Source and installed suites passed 694 each. Planner 25, boundary 16 and diagnostic 14 passed. All 108 sensitivity checks matched. Source and wheel archives retained 62 passes, three inherited failures and one warning each. This change affects only private diagnostics.

## Accounting knowledge plan

Planning at `8f8ee3e` under #10 and #8. The [equity checks](#r16-13-class-level-checks) and [cutoff review](#r16-15-cutoff-eligibility-review) motivate two independent priorities. Start [R16-22 and R16-17](../ACCEPTANCE.md#valuation-dependencies-and-accounting-knowledge) in backlog order. Trace each refusal to affected outputs and persist reusable accounting knowledge separately from issuer decisions. Measure actual cross-issuer transfer before crediting a benefit.

The local retrieval work does not run the [isolated investigation study](#r16-14-interpretation-study-boundary). Reassessment cannot replace common-claim proof, the installed coverage run or independent acceptance. Preserve all financial, acquisition, holdout and R19 restrictions. This checkpoint changes planning only.

## R16-22 Dated dependency audit

The installed baseline reproduced the single and batch control results, rights and price withdrawal, reinstatement and offline refresh. The private original-table check replayed identically. Traced each unmeasured column period to its original endpoints and separate accounting gates. The graph and method addenda distinguish direct dependencies from diagnostic gaps. See `test_price_and_settlement_do_not_change_frozen_anchor` and `test_shared_gaps_and_unknown_endpoints`. Installed read-only checks independently withdrew level inputs and quote evidence on copies and checked restoration. No added financial eligibility or policy approval. Retain the separate independent review and ownership requirements.

## R16-17 Private accounting records

Added the opt-in [accounting repository](ACCOUNTING-KNOWLEDGE.md). Reimported validated profiles, issued decisions, investigation histories and rejected interpretations on a private copy across process restarts. Identical heads and source evidence, earlier versions recoverable. See `test_restart_supersession_and_rights`. Historical labels confer no approval. No change to valuation or profile files.

## R16-18 Accounting context matching

Matched a positive consolidated temporary-interest presentation across different reporting calendars. The same test refused a directly reported zero. Replay on a later observation recomputed the ties, while stale evidence, foreign local authority and overlapping scope withheld selection. See `test_competing_versions_are_not_precedence`. A candidate identifies a line for investigation without approving the original issuer or another class.

## R16-19 Offline proposal checks

Local structured search found relevant and contrary evidence and omitted target answers, unavailable history and withdrawn rights. Recomputed the proposed line from original observations. Withheld on missing citations, changed amount and incompatible scope. See `test_no_authority_from_free_form_or_uncited_answers`. Retrospective checks only. R16-14 remains blocked on isolation and an independent baseline.

## R16-20 Independent rule release gate

The original presentation and a second issuer passed the line checks. A zero temporary balance failed as required. Attempted local promotion failed and suspension, selective dependency checks, amendment refusal and earlier version restoration passed. See `test_no_local_approval_or_quote_invalidation`. Only enforcement is complete. No independent release exists for this exact pattern and policy.

## R16-21 Retrospective transfer benchmark

Froze original exception instances and dated occurrence links before comparing the same accounting ancestors in two clean private stores. Repeated the lookup unchanged and challenged it with changed evidence. See `test_comparative_observation_does_not_duplicate_same_filing` and `test_empty_is_unmeasured_and_missing_attempts_fail`. The candidate remains unreleased. No automatic transfer credit. Amendment and liability evidence and an independent policy disposition remain necessary. No fresh blind test.

## R16-23 Retained evidence reassessment

Replayed the installed single and batch paths under #10 at the unchanged ticker implementation. The final wheel at `8bc7e6d` reproduced the frozen off/on receipts after separating the independent release list from its code fingerprint. The opt-in rule check runs separately over the same accounting snapshots. No approved automatic treatment, added or lost result, or changed economics. Fresh stores reproduced first, previously assisted and refresh reports. Rechecked all dated exclusions and the separate development comparison. Unchanged refresh required no downloads or renewed decisions. Analyst minutes remain unknown. No new blind or model study credit.

Private evidence includes the per-date charter comparison, original citations, counterexamples and next tests. Existing conditional inversions repriced at all three hurdles to within one cent. Funding, persistence, withdrawal and restoration checks passed. Offline desktop and narrow browser checks matched HTML and JSON. The leading accounting issues still require original liabilities, event review and evidence for allocation and gross settlement. The owner and independent reviewer retain their decision rights.

Source and clean installed suites passed 704 each, planner 25, boundary 16 and diagnostics 14. All 108 sensitivities matched. Source and wheel review archives had 62 passes, three inherited `a3d1fcf` failures and one warning each. Earlier Windows temporary-path and stale build errors were isolated by rebuilding from a clean file set. No changes to financial policy, coverage thresholds, previous holds or review status. R16-13, R16-14, R16-16, R16-11 and R16-04 remain separate.

## R16-24 Class amendment item matching

Under #10, whitespace around a comma-separated item could hide an unreviewed class event. Match the three complete item codes after trimming and keep raw review equality. The three padded variants in test_preopening_amendment_cannot_be_dropped_or_moved_to_another_accession failed before repair and passed afterwards. The original compact case, stale reviews and test_padded_unrelated_items_leave_window_unchanged passed. The two partition failures remain for R16-25.

## R16-25 Incorporated filing history

Under #10, test_mixed_leads_preserve_recent_when_unrelated_page_is_missing and test_empty_recent_and_acceptance_boundaries now pass. Portable evidence binds the catalog to the same submissions bytes. Exact positive lookups inspect available historical partitions and withhold a filing if a missing page overlaps it. An incomplete search cannot produce an amendment proof. The two formerly failing archived cutoffs now resolve the original accession and lose it on page withdrawal. All 65 expanded archive cases passed locally with one existing pytest warning.

## R16-26 Statement recovery diagnostics

Under #10, test_precision_diagnostic_keeps_all_bounds_without_choosing_a_value and test_conflict_diagnostic_refuses_mixed_bases_and_missing_precision guard the comparison. With the package installed, run `python -I tools/check_statement_recovery.py STORE RIGHTS FINANCIAL_ID CUTOFF` offline and keep its JSON private. It reopens the snapshot, rebuilds each primary period and reports alternatives, cash and income captions and closing share checks separately.

All 46 conflict groups across 11 dates had overlapping ranges. No amount was elected. A broader productive asset caption appeared in all 26 missing capital expenditure slots, but the two captions also coexist and can differ. Of 20 missing sales slots, 10 had general revenues and 10 had a tax-inclusive caption. The 10 alternate pretax slots also need scope review. test_cash_caption_overlap_never_supplies_a_capex_value and test_treasury_diagnostic_requires_all_three_points guard against substitution. No changes to claim treatment or coverage rules.

## R16-27 Filing impact and portfolio replay

Under #10, the source and fresh installation each passed 715 application, 25 planner, 16 boundary, 16 diagnostic and 10 knowledge tests. Both passed 108 sensitivity cases and all 65 unchanged archived tests, including the three previously failing cases. One pre-existing pytest deprecation warning remains in the archived geometric grid. Offline CLI values, earlier cutoff, decision reversal, replay and report comparisons passed.

Historical replay only. Reconstructed 50 histories with 3,550 dated filing occurrences including 2,542 current reports and amendments. Event selection was unchanged. Across 24 dates, both builds returned identical diagnostics for 120 period slots. All 72 previously captured equity comparisons matched. Of 120 closing share checks, 85 lacked inputs, 19 balanced, 15 showed outstanding equal to issued despite treasury shares and one had a different discrepancy. The private control withheld on revoked rights, early cutoff, issuer mismatch, altered observations and changed mapping. Restoration reproduced the original.

| Retained evidence | Priority | Development |
|---|---:|---:|
| Valid implied growth, first pass | 0/44 | 0/12 |
| Valid implied growth, assisted | 2/44 | 1/12 |
| Valid implied growth, refresh | 2/44 | 1/12 |
| Verified identity | 40/44 | 12/12 |
| Valid profiles per verified issuer | 20/20 | 6/6 |
| Eligible filing histories | 38/44 | 12/12 |
| Reconciled after assistance | 5/44 | 1/12 |
| Conditional or indicative estimates | 2/44 | 1/12 |
| Compatible tier B closes | 2/2 | 1/1 |
| Traceable results | 2/2 | 1/1 |

No additional exclusions or approvals. The installed replay used fresh local copies and the same 23 and 5 historical assistance records respectively. Analyst time is unknown. The unassisted run produced no reconciliations or estimates. All six runs matched the retained plans, accounts, reports, quotes, outcomes and run identifiers. Both refreshes used reads and cache hits only, with zero repeated decisions, downloads, invalidations or unexplained failures.

Statement normalization remains the first obstacle at 15 priority and 9 development dates. For R16-28, independently verify the filing changes and compare conflicting amounts to the statement face and notes, including a disjoint or changed-vintage control, before deciding on any accounting rule. Common ownership evidence and coverage thresholds remain open. No live acquisition, blind evaluation, forecasting or UI work.

## R16-29 Original statement locations

Under #10, test_face_trace_refuses_changed_source_and_ordinal checks the byte digest, cell locator, context, units and split closing parenthesis. test_displayed_sign_must_match_the_entire_cell guards against a double reversal. All 25 targeted cases passed. Adding `--face` to the private statement recovery command retains table indexes, original observation keys, captions, tagged values and visible signs where available. The 46 competing groups included 19 with two table occurrences, 21 with a table and text outside tables, and six with three table occurrences and text outside tables. A location is evidence for review, never precedence.

## R16-28 Independent filing review

The [independent reviewer](reviews/c7dec6b/README.md) accepted c7dec6be19ebb24541be1070194a3eed425cd629 for filing integrity and diagnostics only. Two weighted-share observations lie on a rounding boundary. No accounting election, ownership, coverage or release approval.

## R16-30 Provisional statement amounts

Under #10, the [optional statement view](INTAKE.md#inspecting-alternate-statement-captions) isolates source-linked cash and revenue proposals from approved amounts. test_investing_candidate_rejects_overlap_unexplained_difference_and_wrong_sign, test_detail_before_cost_requires_full_signed_tie and test_precision_center_does_not_elect_a_rounding_tie passed with the 28 targeted checks. The seen development cases produced 26 cash and ten general revenue candidates. Ten tax-inclusive revenue slots and ten pretax slots preceding equity-method results stayed withheld. No changes to reported amounts, mappings, decisions, forecasts or prices.

## R16-31 Normalization replay

Under #10, source and fresh wheel at [f4456c1](https://github.com/prashsub/AccountingForValuation/commit/f4456c129935a7dd153214507cb71225475e268d) each passed 722 application, 16 boundary, 25 planner, 16 diagnostic and 10 knowledge tests, 108 sensitivities and 65 unchanged archive cases. The geometric grid retains its pytest deprecation warning. Package contents matched all 184 tracked application files. Installed CLI demo, earlier cutoff, HTML and JSON, decision reversal and replay passed.

Run the [private command](INTAKE.md#inspecting-alternate-statement-captions) with and without the flag against the same dated financial IDs. Across 24 seen dates and 120 period slots, the two builds produced byte-identical evidence. Removing the additional view matched the earlier results in every slot. Three direct on/off replays, modified captions, changed subtotals, revoked local access, premature cutoff, wrong issuer and changed source bytes exercised withdrawal and restoration on copies. Both share-count boundary cases and all other conflicting amounts remain unelected.

The 26 equipment proposals represent 18 distinct document contexts across six development dates. All three coexisting purchase presentations were withheld. Ten general revenue proposals represent seven distinct document contexts across two development dates. These eight statement dates are opportunities pending review. Ten tax-inclusive slots need a tax bridge. Ten alternate pretax presentations tied through tax and equity-method results but do not establish the requested pretax definition. No approved statement or valuation gains.

The retained unassisted and assisted results remain the [R16-27 baseline](#r16-27-filing-impact-and-portfolio-replay). This revision reran installed refreshes on disposable copies. All results, reports and run identifiers matched. Valid inversions remained 2/44 priority and 1/12 development, with 420 and 146 cache hits respectively, zero new financial calculations, repeated interventions or downloads. The workflow still republishes local plan and request metadata. The historical timing field exists only in the reference wrapper. No new analyst time measurement, live acquisition or unseen evaluation. Normalization remains the first stop on 15 priority and nine development dates.

## R16-32 Independent normalization review

The [separate reviewer](reviews/f4456c1/README.md) independently reproduced all 36 calculations on f4456c129935a7dd153214507cb71225475e268d and accepted the optional diagnostic report. No default mapping, claim, valuation or coverage change was approved.

## R16-33 Index control

Under #10, the owner prioritized broad screening. The [control](INDEX-CONTROL.md) processed 503 listings for 500 CIKs from two pinned public inputs. The separate read-only method reviewer accepted positive reported EPS as an illustrative flat next-year proxy, subject to dated evidence and claim checks. The reviewer independently reproduced 354 positive diluted EPS cases with a 550-day limit and flagged a superseded filing. With the stricter 500-day limit the control retained 352. All 1,056 hurdle calculations reproduced the earnings inputs. No ending-share, market or detailed-ledger conclusions follow. This run exercised the control functions in V8. The workstation disconnected during the primary SEC download. The Node file wrapper, Python archive workflow and five-year coverage require separate execution.

## R16-40 Offline index intake

test_full_denominator_immutable_replay_and_changed_member passed with 500 identifiers, a missing archive member, a changed member, a mismatched issuer and an unchanged replay. Pinned roster and control file matched their expected Git blob IDs. Network acquisition remains optional.

## R16-34 Annual index observations

test_conflict_amendment_and_cutoff and test_known_late_or_transition_blocks_fallback exercise dates, original filings, amendments and transitions. test_competing_filings_and_shares rejects disputed five-year histories. The local format and rollback are in ADR-015.

## R16-35 Preliminary index screen

Eleven focused tests passed including test_price_cannot_change_annual_screen, test_missing_equity_evidence_preserves_eps_only and test_exact_uncertainty_boundaries. Independent advance review of 18cc271 found two precision leaks and four filing or share issues. Six newly failing examples now pass. The opt-in implementation awaits formal independent review. Existing financial defaults are unchanged.

## R16-36 Index cohort replay

The installed wheel repeated the source batch on the December 27 roster at the December 30 cutoff. All 500 Company Facts members were reused. The immutable output check passed on e6d1f571672c6e06ea4f2f8772b633705b2572c0b16b7465a2035dca6e1d6a29. 503 listings, 500 issuers, 497 filing candidates, 495 current annual durations, 477 with five observed durations, 349 usable histories, 348 EPS screens including 109 with book and no actual prices. At 10%, Amazon produced $72.90 including $3.45937 residual on $38.30631 book. Microsoft produced $180.00 on basic EPS only. These are unnormalized annual illustrations. See the [method and interruptions](INDEX-SCREEN.md).

## R16-37 Independent annual screening review

December 30, 2026. The separate read-only reviewer accepted 22d3390a4d0947f8a5e71c060b6a79e174d5a647, tree dd528680e65ca253dfe2e1dc6aa8de1a86f54597 (same tree as GitHub 24b875184dd3b3f36998aaad6164684ee1945f06) for opt-in experimental use. Planner confirmed eligibility. Eleven focused tests passed. Independent mutations confirmed late amendments, newer late or transition filings, competing accessions and disputed shares no longer promote unsupported results. Four precision ties withheld inversion. Three positive controls repriced within a cent. Static review only for downloading. No live prices, adoption or assisted-review gates were authorized.

## R16-39 Direct preferred evidence

The [workstation run](INDEX-SCREEN.md#december-30-2026-workstation-run) separated 107 missing closing counts, 104 specialists and 78 missing preferred proofs on the first pass. test_preferred_issued_zero_requires_direct_uncontested_report failed before the change and passed afterward. Using direct PreferredStockSharesIssued zero added eight book cases with no losses. An independent read-only reviewer accepted local 5937f685834931b69dcb68b730cc7f8f9ac29fea, tree d6da32c95807a773032e1b5bd05688d9c49a85cd (GitHub 82bd1a9ee47c896b1a84a92baa452c402c917fd6) for opt-in screening. They ran 12 tests and independently checked NVIDIA and Microsoft Company Facts records, including removal and restoration of the NVIDIA zero. Their review did not cover the whole cohort or actual prices.

The implementation run checked all eight added cases against the archive, recomputed 1,044 EPS capitalizations and 351 residual and book calculations with decimal arithmetic, then reproduced all six run files with the installed wheel and 500 cache hits. Source and installed suites each passed 734 tests plus the boundary, planner, diagnostics, sensitivity, archived and knowledge checks. The archived grid retains a pytest parameterization deprecation warning. Demo, dated scan, price isolation, reversal and replay passed. The inspected wheel contains 188 package files and distribution metadata. R16-38 remains an owner decision. No market file, new forecasting, interface, cloud execution or paid source was used. Keep #10 open for coverage.

## R16-41 Separate specialist diagnostics

test_specialist_scope and test_immutable_input passed. Verified the frozen 503-listing, 500-issuer price-free digest. The private local pass found 64 parent returns and 27 REIT operating cash flows including 12 with a positive reported common dividend payment. No new common-share valuations. Experimental until independent review.

## R16-42 Price gap and research ranking

Six offline index comparison tests passed, including test_research_receipts_and_withdrawal, test_receipt_conflict_review_timing_and_boundaries and test_one_session_ranking_and_replay. The 23 focused checks covered the existing annual and market controls. Receipt tests use invented amounts and confer no price permissions. Await independent method review and separate source selection.

## R16-38 Private SEC selection

The owner selected dated unadjusted USD closes explicitly reported in public SEC filings for private screening only on December 30. Match the common claim and verify split and event history. No other provider, publication of prices, automated job or commercial use was approved. The source choice is separate from receipt verification and the resulting coverage.

## R16-43 Independent comparison review

The independent read-only reviewer accepted local 5c6707d8c93dd7b70413566b7f4ec65265d3cd0d, tree d8a800ae55c59ca116df5440391b07eb16cf3257 for the opt-in method. An earlier challenge found unequal floating point rounding for identical price gaps at 09c6d93. test_exact_price_gap_agrees_across_earnings_and_book reproduced it. The reviewer confirmed 24 focused passes, 120 decimal calculations, four alphabetical tie groups, six independent refusals and zero ranks without receipts. The reviewer verified all 104 specialist cases, 64 returns, 192 parent residuals, 27 cash flows and 12 ratios. No price permissions, issuer events, specific quotes, deployment or investment decisions were verified by that review.

## R16-44 Private market trial

The installed package matching GitHub 95d865d61aaa6f8a67cc149533c60841399e8ae6 reproduced the [first session](INDEX-MARKET.md#first-session) on the workstation. Of 13 dated closing statements in SEC public filings, ten tier B price comparisons passed, three distribution cases were withheld and two companies supported growth at 8%, 10% and 12%. The selected group cannot represent the index. Source and wheel outputs matched byte for byte. Removing all grants in a separate replay removed all prices. Restoring them returned the same ID. The original annual files remained unchanged. Decimal recomputation checked all 30 gaps, their fractions, ordering and six repricings.

Each suite passed 741 tests, 16 boundary, 25 planner, 16 diagnostics, two sensitivity, 53 and 65 archived checks, and ten knowledge checks. The existing archived pytest parameterization warning remains. Wheel contents and install paths checked. Demo, dated scan, reversals, price isolation and replay passed. No market data, local grants, generated results or credentials were staged. The scorecard remains 500 attempted, 349 usable histories, 117 book cases and two growth comparisons versus 500, 450, 400 and 375 targets. Keep #10 open. Forecasting and interface expansion remain on hold.

The independent reviewer also checked the local extracts and all 13 amounts and locators against the private receipts. Ten ranks, 30 gaps and fractions, six implied growth results and all hold counts agreed. This separate check did not reverify public pages, source rights or corporate actions.

## R16-45 Historical export intake

test_settlement_previous_session_and_missing_marker, test_settlement_rejects_changed_identity and test_settlement_share_change_is_not_an_adjustment passed. Both November archives reconciled to 112,832 data rows and their share totals. The same 501 listings retained distinct, stable clearing IDs. The files contained both missing markers and one-cent entries. Both are excluded. The pinned Company Facts archive supplied later share observations for the review template.

## R16-48 Settlement source selection

The owner authorized free November SEC settlement files for private indicative comparisons with the previous close convention. This decision covers no other provider, publication of the private data, automation grant or promotion into the reviewed dividend and growth workflow.

## R16-46 Private settlement comparisons

test_pinned_approval_and_gap and test_separate_settlement_run_revoke_and_replay passed alongside the three intake tests. The [opt-in command](INDEX-SETTLEMENT.md) binds the private export to the annual snapshot and current approval. A missing grant suppresses prices, ranks and history. Changed pins fail. The local source trial withheld 15 of 317 candidate comparisons. No reviewed market output changed. See [ADR 017](ADR-017.md).

## R16-47 Settlement reader review

The independent read-only reviewer accepted be7e3e62167b60a60fcae8de590251557642a585, tree 00088534d6c122c9fb4ef98f78b435d6e8d4db30, with private review and grant revision 2 only. A superseded filing withheld on all dates reduced the first trial by one company. The reviewer checked 112,832 source rows, previous sessions, 501 stable listing identities, 347 crosswalks, five supplied controls and 7,851 signed calculations. All 301 ranks and 199 issuer holds reconciled. No accepted case relied solely on same-day share evidence. All five files and pointer matched the in-memory replay. Withdrawal suppressed results, restoration reproduced the ID and substitution, isolation and session challenges failed closed. This review did not reopen external control pages or establish complete corporate-action histories.

## R16-49 November installed run

GitHub d8d56e52481f70f84377de9ddacebeba9c0a24c8 matches the independently reviewed tree. The workstation [installed run](INDEX-SETTLEMENT.md#november-2026-workstation-run) reached 301 distinct companies on November 12 and 312 across 18 sessions. All 2,617 prices traced to their source lines. Decimal checks reproduced 7,851 rate cases. Five prices agreed with separate filing controls. Installed and source files matched byte for byte. Withdrawal left zero prices and ranks. Reinstatement reproduced the same outputs. No private records, grants or reports were published.

Both source and installed environments passed 746 tests each, plus 16 boundary, 25 planner, 16 diagnostics, two sensitivity, 53 and 65 archive and ten knowledge checks. The inherited archived pytest warning remains. Wheel inventory, installation, demo, dated scan, reversal, price isolation and replay passed. The charter counts are unchanged at 500/500 attempted, 349/450 usable histories, 117/400 book screens and 2/375 reviewed growth comparisons. There are 348 positive EPS screens. Keep #10 open for those gaps. No new forecast or UI work.

## R16-50 Annual cover evidence

The frozen settlement run reproduced 301 comparisons with 99 annual book proxies. test_cover_requires_same_annual_and_unique_nearby_shares checks the separate share evidence against the same accession, issuer, filing and period. Of 107 companies lacking annual closing counts, 75 had one eligible same-filing cover observation, including 69 of 92 with November 12 prices. This is a candidate count only.

## R16-51 Private residual sensitivities

The owner requested indicative growth on the November sample. The new reader requires distinct derived-use consent. See [ADR 018](ADR-018.md) and the [guide](INDEX-IMPLIED.md). All 29 index tests passed, including test_residual_sensitivity_reprices_and_keeps_intervals_separate, test_growth_permission_is_separate_and_withdrawable, test_no_assumed_zero_claim_or_weighted_share_substitution and test_prior_candidate_does_not_reuse_later_filing. The source trial exercised all 503 listings and 2,617 accepted historical observations without changing older results.

## R16-52 Independent sensitivity review

The independent read-only reviewer accepted cfe0e4fa464ddd345bd7d790f63bbc738d10a3de, tree c0db5387f992e6aa604fdc76960f1de94688662d, only for opt-in indicative sensitivities. The reviewer reconciled 503 listings, 500 issuers and all three rates. Decimal checks covered successes, refusals, all valid corners and negative residual controls. The 2,603 historical point-rate cases repriced within a cent. None of the 1,706 range-only cases exposed a point. All six files replayed byte for byte. Either withdrawal suppressed dependent results. Changed scope, month, grants and output overlap failed closed. Issuer precision, ownership, event history and investment suitability remain unverified.

## R16-53 Installed historical sensitivities

The installed [November 12 run](INDEX-IMPLIED.md#november-12-2026-results) reproduced all six files at the independently accepted tree. Both withdrawal paths removed all prices, points and ranges. Restoration reproduced the same ID. Of 301 price matches, 107 had a point at 10%, 62 only a conditional range and 132 neither. Of 24 filings selected after the session, 12 earlier annuals supplied candidates only. The [recovery priorities](INDEX-IMPLIED.md#where-coverage-can-improve) retain all 500 issuers. Forecasting and UI remain paused. No private data in the distribution.

Each of source and wheel passed 751 tests, 16 boundary, 25 planner, 16 diagnostic, two sensitivity, 53 and 65 archive and ten knowledge checks. The inherited archived parameterization warning remains. Wheel inspection, install isolation, demo, historical replay and reversal passed. Unchanged scorecard under #10 at 500/500 attempted, 349/450 histories, 117/400 annual book proxies, 348 positive basic EPS screens and 2/375 reviewed growth comparisons. No promotions or losses.

## R16-54 Recovery evidence inventory

Replaying the frozen annual, grant, consent and two settlement archives reproduced the previous output ID with 107 points and 62 ranges on November 12 at 10%. All 29 index tests passed. The 81 unresolved allocation cases include common capital components, 34 cover proxies can be checked against fiscal counts, and 24 later filings have prior candidates or exclusions. Compare on the original roster and date.

## R16-55 Reconciled evidence and rematching

The opt-in [recovery reader](INDEX-RECOVERY.md) follows [ADR 019](ADR-019.md). All 36 index tests passed, including test_components_require_exact_common_reconciliation, test_unsupported_claims_are_never_promoted_to_points and test_rematch_requires_new_annual_identity_and_later_share_points. The initial trial found an unrelated multi-currency component on a directly supported parent book and conflicting fiscal and cover counts in several recoveries. Scope units to the inputs used and refuse divergent counts. The revised source run produced 159 points and 48 conditional ranges at 10%. No annual or reviewed method changed. Independent challenge then identified one proposed range-to-point promotion with divergent counts and no unique cover corroboration. test_direct_discrepancy_requires_cover_corroboration now prevents it. test_earlier_direct_book_retains_reported_equity also checks the underlying amount for earlier direct-book outputs. All 38 index tests passed.

## R16-56 Independent recovery review

The independent read-only reviewer accepted 138bd813693c7382f7c684781e1b34bea9bd3001, tree d4422a0562bd3569b4b3b5f09844d615ffe10dba, for private conditional screening only. The prior 9d0f677 trial exposed a conflict in reported versus derived shares and incomplete earlier equity fields. The revision withheld two new point candidates, including a further earlier filing with conflicting fiscal and cover shares. Every retained calculation base now carries equity. Nine focused tests passed. Independent checks verified 322 prices, 23 earlier identities, 21 rematched prices, all three rate counts, 476 point-rate cases, 140 range-rate cases and interval corners. All five files reproduced. Three withdrawals removed dependent results. Changed pins and overlapping outputs were refused. Ownership, settlement events and allocation assumptions remain conditional.

## R16-57 Installed recovery comparison

GitHub implementation 5ebb8c21653688d283a1c091d17f41a6088d8085 matches the reviewed tree. The approved workstation [recovery run](INDEX-RECOVERY.md#november-12-recovery) met the 150 point and 200 combined targets with 157 points and 48 ranges. Without 13 ranges conditional on senior exposure, combined coverage is 192. Of the prior points, 20 changed after replacement of the cover denominator. Four prior ranges were withheld. All 322 closes traced to the settlement rows. All 476 point-rate cases repriced to a cent. Decimal checks of 140 range cases and 4,928 stress corners passed. Withdrawing any of three permissions removed all prices and growth results. Installed and source results and restored outputs agreed byte for byte.

Source and installed suites each passed 760 tests, 16 boundary, 25 planner, 16 diagnostics, two sensitivity, 53 and 65 archive and ten knowledge checks. The existing archive parameterization warning remains. Wheel contents, installation, demo, reversal and replay passed. No forecast or UI changes. Private reports stay on the workstation. Keep #10 open with the unchanged scorecard of 500/500 attempted, 349/450 usable histories, 348 positive EPS screens, 117/400 annual book cases and 2/375 reviewed growth comparisons.

## R16-58 Financial baseline

Replayed the unchanged recovery screen from the frozen local inputs at 10% on November 12. The result matched the previous run byte for byte, with 157 points and 48 ranges. Examined all 77 financial specialists separately from REITs, including preferred carrying claims, share classes, amendments and dated identity matches. The existing 38 index tests passed.

## R16-59 Financial claims and coverage

The new opt-in [financial comparison](INDEX-FINANCIAL.md) follows [ADR 020](ADR-020.md). The initial import failure preceded implementation. All 46 index tests passed, including test_carrying_value_excludes_liquidation_and_par and test_issuer_counts_are_exclusive_even_with_multiple_listings. The source trial added 43 points and three ranges. The issuer ledger reconciled 500 distinct companies and preserved 27 REIT holds. Independent challenge of da060b1 exposed malformed approval flags, premature note dates and incomplete amendment checks. Extended test_note_rejects_wrong_issuer_and_future_evidence and test_amendment_must_match_without_revised_amounts reproduced the failures. Require literal affirmative flags, filing availability and matching balance and share facts. No default changes.

## R16-60 Independent financial review

The independent read-only reviewer accepted 5ba08edb85e6e7791036d47906be17bb7911a219, tree a2f5d4db3b74bae69eb5a179e9496f86039086a8, for private conditional use. Eight focused tests passed. The revised reader refused 30 malformed flags, 15 premature evidence dates and three altered amended balances. All seven files reproduced. Each of four withdrawals suppressed values. Changed pins and overlapping outputs failed closed. The review traced 64 new closes and their annual EPS and checked 61 calculation bases, including 25 preferred deductions, four class aggregates and one issued-share correction. The other 426 listings retained their calculations. Independent arithmetic reproduced 605 point-rate cases and 151 ranges including corners. External filing exhibits were not independently reopened. Class rights, allocations, amendment explanations and event history rely on the private evidence review.

## R16-61 Installed financial comparison

Verified GitHub implementation f120995b0a0e1d97f3b18aa09c00a98b17bda76b at the reviewed tree. The November 12 [financial comparison](INDEX-FINANCIAL.md#november-12-financial-results) reached 200 points and 51 additional ranges at 10%. All 386 prices traced to settlement lines. Decimal checks reproduced 605 points, 151 ranges and 6,048 corners across three rates. Source, installed and restored exports matched byte for byte. Each of four permission withdrawals cleared prices and dependent values. Fifteen points depend on supplemental filing reviews. Prior results were preserved. The [roadmap](../ROADMAP.md#sp-500-coverage-roadmap) covers 500 companies and identifies 36 priced holds to investigate first.

Both environments passed 768 tests, 16 boundary, 25 planner, 16 diagnostic, two sensitivity, 53 and 65 archive and ten knowledge checks. The existing archive parameterization warning remains. Wheel isolation and contents, demo, reversal and replay passed. No live settlement refresh, public data export or release. REITs, forecasting and UI expansion remain paused. Keep #10 open for the wider R16 work. The scorecard remains 500/500 attempted, 349/450 usable histories, 348 positive basic EPS screens, 117/400 annual book cases and 2/375 reviewed growth comparisons.

## R16-62 Priced hold inventory

The original financial screen reproduced all seven files byte for byte at 200 points and 51 ranges. All 46 existing index tests passed. The 36 priced holds comprise 21 missing closing counts, nine discrepancies and six unresolved claims. An adequate share count does not guarantee a convergent result.

## R16-63 Annual claim evidence

The [optional claims reader](INDEX-CLAIMS.md) follows [ADR 021](ADR-021.md). After the initial import failure, 55 index tests passed including test_net_count_cannot_deduct_treasury_twice and test_preferred_roll_requires_reported_cash_and_issuance. The first trial added 19 points and two ranges. A preferred capital roll-forward supported one further point from those ranges. The revised trial yielded 220 points and 52 ranges at 10%. No price or prior estimate changed. Independent challenge exposed duplicate document paths and contradictory zero share counts in hypothetical inputs. Three tests reproduced the failures. The revised guards reject both cases.

## R16-64 Independent claims review

The independent read-only reviewer accepted 48c4e9b738867af3b8c31dd6a1ec08c1a866c34a, tree 9e889f2702f6a3847462ffaef8178c2860afeb79, for this pinned private screen. Full review at b96bd2a checked all 36 identities, filing dates and EPS records, all 30 bases, 663 point-rate cases, 154 intervals and stress corners. Five withdrawals cleared results. Wrong pins and output overlap failed closed. The subsequent review passed 18 focused tests and all 12 zero-share challenges. Both multi-document reviews used distinct paths. Six preferred deductions reproduced. Three EPS quotient differences remain disclosed. The implementation writer confirmed basic EPS against filings. The independent reviewer checked archived facts and did not independently reopen exhibits or review rights.

## R16-65 Installed priced holds

Installed replay of 48c4e9b reproduced all seven output files from source, and all seven previous financial files reproduced under the refactored exporter. All five withdrawals suppressed values. Restoring permissions reproduced the same ID. The [36-company result](INDEX-CLAIMS.md#november-12-results) reached 220 points and 52 ranges at 10%, three below the combined objective. Preserved all prior prices and estimates. Reconciled 386 prices, 663 point-rate calculations, 154 ranges and 6,536 corners. See the [remaining coverage priorities](../ROADMAP.md#sp-500-coverage-roadmap). No change to the 27 REIT holds, forecasting or UI.

Both source and wheel passed 778 tests, 16 boundary, 25 planner, 16 diagnostic, two sensitivity, 53 and 65 archive and ten knowledge checks. Existing archived parameterization warning retained. Verified wheel contents, installation isolation, demo, reversal and replay. The scorecard remains 500/500 attempts, 349/450 histories, 348 basic EPS indications, 117/400 annual book cases and 2/375 reviewed comparisons. No new price acquisition or distribution. Keep #10 open for the broader R16 scope.

## R16-66 Annual EPS recovery

Following the original import failure, test_reported_eps_needs_consistent_income_and_mean and test_supplemental_cover_checks_date_totals_and_each_class exercise the [separate filing review](INDEX-EPS.md). Reviewed all nine absent EPS holds. Six had usable EPS notes, three were withheld for unequal claims, timing or nonpositive equity. The session gained six prices, five points at 10% and one model refusal. No change to the original annual or reviewed methods.

## R16-67 Independent EPS review

The independent read-only reviewer accepted 264d20f4637ab9fee9ea8053cfdbd67ea4f9cc5f, tree cc7b3f7522bddd4d82f207e19a01878e52482475, for this pinned private screen only. All 23 focused tests passed. Checked all nine prior cases, six parent amounts, six earnings corroborations and six settlement lines. Four means matched structured records. Two means and class equivalence rely on manual filing review. The reviewer did not independently reopen exhibits. All 494 unaffected listings retained their calculations. Decimal checks covered 677 points and 154 ranges across three rates. All seven replay files matched. Six withdrawal checks, changed pins and overlapping directory checks passed.

## R16-68 Installed EPS extension

The installed [November 12 run](INDEX-EPS.md#november-12-results) reached 392 prices, 225 points and 52 additional ranges at 10% across 500 issuers. Targets of 220 and 275 met. All 392 settlement lines, 677 point-rate estimates, 154 intervals and 6,648 stress corners checked. Six withdrawals suppressed values and restoration reproduced all seven files. GitHub claims checkpoint c1a467bb7680cb792bcfe9ffe16048fbdced0c02 and EPS implementation 967bc3f63e4f4641626123c1546010098e779895 verified on the shared branch.

Each environment passed 783 tests, 16 boundary, 25 planner, 16 diagnostics, two sensitivity, 53 and 65 archive and ten knowledge checks. Existing archive parameterization warning retained. Wheel inspection, isolated install, demo, reversal and replay passed. Manual evidence and the [remaining priorities](../ROADMAP.md#sp-500-coverage-roadmap) are documented. No REIT, forecast or UI expansion. No company results distributed. Keep #10 open with the unchanged scorecard of 500/500 attempted, 349/450 histories, 348 positive basic EPS indications, 117/400 annual book proxies and 2/375 reviewed growth comparisons.

## R16-69 Review remaining cases

Reproduced the prior seven-file screen and 61 offline index tests. Across 62 held issuers, 29 have class or event questions, 21 require filing review and 12 have price identity gaps. Nine have no same-session match. Preserve the original economics and test a separate trailing-period sensitivity for eligible operating-company model holds after this review.

## R16-70 Event and trailing screen

After reproducing the missing import, test_event_split_requires_dated_post_distribution_confirmation and test_event_primary_listing_checked_in_either_order guard [the separate comparison](INDEX-EVENTS.md). Reviewed 65 listings across 62 issuers. Ten matched and nine produced new 10% points. Separately considered 66 prior model holds, calculated 32 trailing cases and recovered 15 points and one range. Manual identity and event decisions remain conditional. No earlier 10% results lost.

## R16-71 Independent event review

The read-only reviewer accepted 7ef00cbb225e86abcaefca40812151120bcd01f0, tree 1e86a99d698a0853b7bd0edc634ad1abb9d55252, for the pinned November 12 private scenario only. Thirteen focused tests and seven replay files passed. Checked all 65 priority listings, 42 changed bases, 735 point-rate results and 156 intervals including denominator shocks. All seven withdrawals suppressed results. Rejected changed pins, cohort and output overlap. The reviewer relied on pinned manual evidence for covers, ownership, effective dates and equivalent units without reopening exhibits.

## R16-72 Installed historical coverage

GitHub implementation 653d297767d15586a80caf8c8378a7b7c5020f75 matches the independently reviewed tree. The [installed private screen](INDEX-EVENTS.md#november-12-results) gained 25 distinct 10% insights and preserved the earlier 277. Annual evidence supports 234 points and 52 intervals. Including the separate trailing basis reaches 249 and 53, with 402 prices. Verified each settlement line, 735 point-rate cases, 156 ranges and 7,912 stress corners. All seven withdrawals suppressed financial results. Restoration reproduced seven identical files. At 8% the method added 19 issuers and lost two. At 12% it added 18 without a loss.

Both source and installed wheel passed 791 tests, 16 boundary, 25 planner, 16 diagnostic, two sensitivity, 53 and 65 archive and ten knowledge checks. One existing archive warning. Wheel inspection, demo, reversal and replay passed. The scorecard remains 500/500 attempted, 349/450 histories, 348 positive EPS indications, 117/400 original book proxies and 2/375 reviewed comparisons. No change to REIT holds, forecasting or UI. Keep #10 open for the broader R16 scope. No distribution of prices or company results.

## R16-73 Historical replay and triage

Reproduced all seven files from the approved session and passed 69 offline index tests. Reviewed 17 financial model holds, 52 outstanding filing, share and price cases and 53 ranges. Additional paid-in capital can sometimes reconcile the complete common statement. Treat a range conversion as a gain in precision only. Apply supported interim repairs to other prior economic holds separately.

## R16-74 Historical claim expansion

After the initial import failure, test_expansion_senior_evidence_cannot_be_ignored and test_expansion_cover_cannot_replace_a_direct_observation protect the [opt-in review](INDEX-EXPANSION.md). The 17 financial holds supplied five new points. The 52 evidence holds supplied seven points and one range. Fifteen of 53 ranges converted. Additional comparable periods on other economic holds supplied ten points and one range. Preserved every prior 10% result. No change to earlier applications or permissions.

## R16-75 Independent expansion review

The read-only reviewer accepted feeb8ed9deab7fe269be2f6ff4617dd9a136d90d, tree f4f89751b358a22fd9375d5d85c4e3bba9d5ff3a, only for the pinned private session. All 25 focused tests and seven replay files passed. Reviewed 224 eligible cases, traced all 42 changed bases, confirmed predecessor and split evidence, checked 835 point-rate estimates and 114 intervals and rejected changed pins, incomplete cohorts and evidence overlap. Expansion and event withdrawals cleared dependent values. The reviewer relied on pinned manual evidence for one preferred deduction, two annual income supplements, printed counts, succession and conversion rights without reopening the external exhibits. No approval of a default method or distribution.

## R16-76 Installed expansion coverage

GitHub implementation 4e232f227d14ea761c13e2d8068b7fe256ff5725 matches the independently accepted tree. The [private installed run](INDEX-EXPANSION.md#november-12-results) reached 286 points and 40 ranges at 10% on 412 same-session prices. All 302 earlier results retained coverage. At 8% there were 18 additions and one loss. At 12% there were 17 additions without a loss. Verified 412 price lines, 835 point-rate calculations, 114 intervals and 9,448 stress corners. Source and installed results matched across all seven files. Eight separate permission withdrawals suppressed dependent data. Restoration and the unchanged prior screen reproduced.

Each environment passed 800 tests, 16 boundary, 25 planner, 16 diagnostic, two sensitivity, 53 and 65 archive and ten knowledge checks. One existing archive warning retained. Wheel inspection, isolated install, demo, reversal and replay passed. Scorecard unchanged at 500/500 attempts, 349/450 histories, 348 earnings indications, 117/400 original annual book proxies and 2/375 fully reviewed comparisons. No REIT, forecast or UI expansion. Prices and company results remain private. Keep #10 open for the broader R16 scope.

## R16-77 Session replay

Replayed R16-76 from the pinned offline inputs. All seven artifacts matched 01b46d4fbd3b5187b3fc548008d5bb063f4e869343a8b0e1210215203c0a1925 byte for byte. The 78 index tests passed. Baseline 286 points and 40 ranges. Annual caching lacks a dated quarterly change ledger. Preserve 27 paused REITs and distinguish any historical sensitivity from the baseline.

## R16-78 Statement refresh and sensitivity

Added test_refresh_zip_rollforward_and_damage and test_history_permission_and_withdrawal with four other offline regressions. Six passed. The subsequent test_refresh_age_and_ordinal_are_not_filing_revisions reproduced two false revisions caused by aging. The corrected ledger shows two aging records separately and ignores positional changes. Both statement cuts cover 500 issuers. Repeating the December cut reused 500 and reproduced the snapshot. The opt-in November comparison has 301 points and 39 ranges including 13 separate median cases. Repriced 875 point-rate results and checked 110 intervals and 9,752 corners against 419 source lines. R16-79 independent review and installed gates pending.

## R16-79 Independent refresh review

Independent read-only reviewer accepted 49539a9ef28a01988f3e24ee42462e06247888d1, tree 46c622c7dcdeff09b83a3fadff0226286f761c8d, for the two pinned statement cuts and private November 12 sensitivity only. Verified 16 focused tests, snapshot hashes, membership, filing dates, durations, 27 annual advances, 38 quarterly advances, one quarter added and two age-only changes. The unchanged history path reproduced seven files at d2ca01f. Withdrawing the latest or upstream expansion grant suppressed dependent data. Stale pins, cohort changes, wrong snapshot and overlapping output were refused.

Checked the 15 updated settlement rows, 65 annual EPS observations including nine nonpositive, 13 medians, the rolling numerator and a component point within the prior interval. Independent Decimal checks passed 875 point-rate results, 110 intervals and 9,752 corners. All 27 paused REITs were preserved. Manual printed and class evidence was accepted as pinned without separate external retrieval. Historical medians remain selected sensitivities with structural decline and comparability risk. No default change, ranking, distribution or deployment approval.

## R16-80 Installed refresh verification

The reviewed local implementation tree is identical to GitHub checkpoint 74fe2eabfd4efef76131c78c0a10e38555b649be on the feature-branch history. The workstation used an isolated checkout. The [refresh guide](INDEX-REFRESH.md) describes the on-demand process, grants, selective sensitivity and limitations.

All seven private comparison files matched between source and installation. Nine separate withdrawals suppressed dependent values and restoration reproduced run e898f1b420f6488251d210a389d5325ae8eea386f9758ec6319d1c346418cc0d. The installed refresh reproduced both snapshots and the corrected change ledger, then reused all 500 records with no new changes. Both cutoffs used the same SEC archive on a fixed cohort. The [roadmap](../ROADMAP.md#sp-500-coverage-roadmap) identifies 18 held issuers with new statements for a later approved session. November prices remain frozen.

Each environment passed 807 offline tests, 16 boundary, 25 planner, 16 diagnostic, two sensitivity, 53 and 65 archive and ten knowledge checks. One existing archive warning remains. Wheel contents, isolated installation, demo, reversal and replay passed. The scorecard remains 500/500 attempted, 349/450 histories, 348 earnings indications, 117/400 original annual book proxies and 2/375 fully reviewed comparisons. At 10% the separate historical screen covers 327 before the median experiment and 340 including it. REITs, forecasting and UI expansion remain on hold. No distribution or scheduled execution. Keep #10 open for broader R16 work.

## R16-81 Unified assessment baseline

Replayed e898f1b420f6488251d210a389d5325ae8eea386f9758ec6319d1c346418cc0d with seven identical files. All 85 prior index regressions passed. Re-selecting statements before November 12 yields 347 usable five-year histories. December evidence belongs to refresh only. The charter preserves prior gates and now measures answer availability.

## R16-82 Unified Penman Investment Assessment

The private trial preserved 301 points and 39 intervals at 10%. It kept 52 price gaps with a held inverse. The dated standalone screen has 346 EPS indicators and 116 book anchors. The combined output has 435 benchmarks and 392 price comparisons. All 95 index tests passed, including test_unified_held_inverse_keeps_anchor_and_signed_price_gap and test_unified_standalone_remains_when_close_unlinked. Independent review and installed verification follow.

R16-82 correction during independent review. test_unified_comparison_excludes_retrospective_metadata reproduced leakage of later filing references in the initial derivative. Restricted comparison evidence to dated inputs and removed retrospective review text from the assessment. Kept original close precision. No historical calculation changed.

R16-82 second review correction. test_unified_empty_price_does_not_count_as_a_match reproduced an empty-string regression in the aggregate price count after preserving literal prices. Missing quotes are null internally. Keep the 419 observed matches separate from 392 comparable claims.

## R16-83 Independent assessment review

Independent read-only reviewer accepted local 98820db62762367fe66b1a109ce2d93c9c58496f, tree b132164751ac379e81641c3b645bf35b8e7fb0bd, for the pinned November 12, 2026 private assessment. Both review findings were resolved. The reviewer reprojected the pinned history in memory, checked the cutoff, 419 literal price matches and 81 blanks, 503 listings, 500 issuers, 2,438 fiscal records, 27 REIT holds and 66 new periods. The 19 focused tests passed. Each of 16 omitted and 16 empty packet inputs prevented market replay. The standalone result contained no price or inversion.

Independent arithmetic matched 1,176 gaps, 875 growth points, 110 intervals and 387 opening-parent returns. Original pre-sensitivity holds remain available in the prior receipt. The reviewer did not repeat the installation or approve any default, ranking or distribution change.

## R16-84 Unified installed replay

GitHub implementation c7ff3ff7f0611c4b7ac12997f8cf9f47e3247aee matches the independently reviewed workstation tree. The [assessment guide](INDEX-ASSESSMENT.md) describes the local private workflow. The 500 issuers include 301 points, 39 conditional intervals, 95 additional benchmarks, 35 diagnostic-only rows and 30 exclusions or insufficient cases. At 10%, 392 price gaps include 52 retained despite a failed inversion. The 419 observations include 27 without compatible comparison inputs. Of 228 point cases with usable November history, 193 have points at all three hurdles without a median proxy. No change to the 27 REIT holds, forecasts or UI.

The installed replay matched all eight files for 4ab581d6dece47d5809c6a24bc516c50fede364bec8be809ae758441f4d8950c and reused 500 cached records. Withdrawal produced the identical standalone benchmark file with no market data. Direct checks matched 419 raw observations, 1,305 earnings capitalizations, 1,038 residuals, 1,176 premiums and fractions, 875 growth points, 110 intervals, 387 opening-parent returns and all 13 median cases. No later accession was retained in the November outputs. The separate change ledger includes 66 issuers with new periods.

Source and installed environments each passed 819 tests, 16 boundary, 25 planner, 16 diagnostic, two sensitivity, 53 and 65 archive and ten knowledge checks. One existing archive warning retained. Wheel inspection, isolated installation, demo, reversal and replay passed. The December control remains 500/500 attempts, 349/450 histories, 348 earnings indicators, 117/400 standalone book anchors and 2/375 reviewed comparisons. The distinct earlier standalone cut has 347 histories, 346 earnings indicators and 116 book anchors. Keep #10 open. Growth sustainability is the next proposed study, subject to owner direction. No distribution or deployment.

## R16-85 Growth study baseline

All eight pinned files reproduced for 4ab581d6dece47d5809c6a24bc516c50fede364bec8be809ae758441f4d8950c with 500 member cache hits. All 108 prior index and growth tests passed. The cohort is 193 issuers with five comparable annual records and all three growth points without median EPS. Use four opening-equity residuals over three intervals, retain all holds and distinguish cash diagnostics from financial-sector analysis.

## R16-86 Historical growth challenge

Added opt-in dated profitability, reinvestment, cash and per-share residual growth diagnostics across three hurdles. The first full trial selected 193 issuers. Two observed share-scale conflicts motivated test_growth_share_scale_conflict_suppresses_per_share_claim. All nine focused tests passed including test_growth_never_compounds_across_loss_or_missing_period and test_growth_withdrawal_does_not_reveal_membership. Final pinned results await independent review and installed replay.

## R16-87 Independent growth study review

Independent read-only review accepted local e06ea52dcc0fd7b217432e69bfaa344086dcba46, tree df598e5bbb4812bbc5ae443ce4e5fdef931fe9b6, for the pinned historical study only. No blockers. The 21 focused tests passed. Verified both receipts, 193 unique issuers, 965 filings before the session, 579 hurdle cases and all six additional tags against the raw archive. Independent Decimal checks passed opening charges, both residual series, repricing, clearing counts, compound growth, incremental return, cash payout and retention. The 32 financials were excluded from industrial cash diagnostics. Omitting the packet or individually omitting or emptying any of 16 inputs suppressed the cohort and dependent results.

The weighted share charge, parent return and gross cash retention are proxies. Three companies switched dividend scope, including one retention comparison. Two shortfalls have small EPS allocation differences. Two issuers cleared negative requirements. This disposition does not approve forecasts, persistence conclusions, changed defaults, installation or distribution.

## R16-88 Installed growth study replay

GitHub implementation e02b010fe9e49194b356819761ec4010ce8c0f7c matches the independently reviewed workstation tree. The [private replay procedure](INDEX-SUSTAINABILITY.md) produced 1a878feea7e09a46da53ea5930834c8a69abb0337c6e10b7cd53e59c4a24899c, five identical source and installed files. Withdrawal suppressed the cohort and all dependent values. Direct checks covered 965 observations, 755 positive-opening ROE calculations, 579 price inversions, 271 comparable growth windows, 150 cash conversions, 110 cash retention ratios and 168 retention comparisons across hurdles.

At 10%, 13 repeated the required pace, 29 cleared it unevenly, 48 fell short and 103 were withheld. Of 13 repeated cases, five also met the illustrative funding test, four fell short and four lacked a comparison. These figures do not establish future performance. Preserve the original 301 points and 39 ranges, 500/500 attempts, December 349/450 histories, 348 EPS indications, 117/400 standalone book calculations and 2/375 reviewed comparisons.

Each environment passed 828 tests, 16 boundary, 25 planner, 16 diagnostic, two sensitivity, 53 and 65 archive and ten knowledge checks with one existing archive warning. Wheel inspection, installation, demo, reversal and replay passed. No REIT, forecasting, UI, scheduled execution or distribution changes. Keep #10 open. Next proposed test is same-claim repricing with a separately authorized later session.

## R16-89 Repricing baseline

Reproduced all five files from R16-88 byte for byte. Owner requested a later private repricing using the existing approved November settlement archives. Use their final observed session and show earlier last observations separately. Freeze the original claims and exclude new filings from valuation inputs. Keep #10 open.

## R16-90 Fixed claim price comparison

Added an opt-in price sensitivity and research screen. The 20 focused tests passed, including test_reprice_latest_never_carries_an_earlier_close_to_target and test_reprice_weakest_year_uses_high_demand_and_preserves_sign. The first private trial found seven ordinary dividend tags mistaken for split signals. Corrected the label with test_reprice_interval_includes_both_boundary_filing_days. Independent review and final replay follow.

### R16-91 Review correction

The reviewer identified missing joint share sensitivity on 17 income-per-closing-share routes. Restored the original joint denominator stress and required reproduction of the previous central rate and both limits on all 579 cases. All 21 focused tests passed including test_reprice_preserves_joint_closing_share_uncertainty. Recheck the corrected tree before accepting.

## R16-91 Independent repricing review

Independent read-only review accepted workstation 4f0965656f3adcd9c80eae0aa752b5364bdad3fe, tree 1bc463e2f0809a1ed1ae08ffe419d77ff82cff88 for the pinned November sensitivity. GitHub implementation 7d5829ec45292ca3caeba45bbba26ad23c2f9f37 has the identical tree. The joint share correction changed 48 pairs of bounds. No shortlist changes. All 16 review tests passed. Independently verified both settlement archives, calendar, security and line identity, filing holds, 579 prior intervals, 531 updated inversions, 253 historical spreads and both selection lists. The independent reconstruction matched 57d18787acf6205f228ec0bf149e33f3ce1223265ae9b1ce88dab78b8335152a. An absent packet and 16 omitted or individually empty inputs suppressed membership and derived data. No recertification of claims or corporate actions and no forecast or distribution approval.

## R16-92 Installed repricing and research shortlist

The [replay](INDEX-REPRICING.md) produced six identical files in source and installed environments, matching the independently reconstructed R16-91 run. Removing authorization suppressed all dependent rows. 107 common-date observations include 64 lower and 43 higher growth requirements at 10%. Of 41 comparable histories, seven cleared all three years and three also met the funding and quality screens. Keep 70 other dates separately identified, including two additional research candidates. Nine periodic filings and seven missing later quotes remain outside repricing.

Each environment passed 835 tests plus 16 boundary, 25 planner, 16 diagnostic, two sensitivity, 53 and 65 archive and ten knowledge tests. One existing archive parametrization warning. Verified wheel contents, installation, demo, decision reversal, replay and withdrawal. Keep #10 open, 500/500 attempts, 349/450 histories, 348 EPS indications, 117/400 standalone book calculations, 301 points, 39 ranges and 2/375 reviewed comparisons. No new provider, REITs, forecasts, UI, scheduled process or distribution. Next proposed step is a filing bridge for the nine intervening reports with validated claim continuity.

## R16-93 Valuation during refresh

Reproduced 500 issuers, 348 annual earnings screens and 117 strict book anchors. Added optional bulk valuation to the existing refresh. All 33 focused tests passed including test_refresh_bridge_requires_matched_ytd_and_retains_a_loss, test_refresh_profile_scopes_tag_fallback_and_forbids_unrelated_amounts and test_refresh_ceiling_never_promoted_and_quote_cannot_change_anchor. Preserved historical evidence and default screening. Independent review and installed verification follow.

## R16-94 Independent bulk valuation review

Independent review accepted local 838bbcc08d4726136e128f7abc7ccce067db34bf, tree 18fe6426a8505f1eefe973180959436cacf30c7f matching GitHub implementation d4c314ca5f7dd4a7f069b52c85b4d0fae19d9d4f, for the opt-in screen only. The 26 focused tests passed. Verified both 500-company statement and strict annual baselines, 21 scoped identity matches without bulk overrides, 370 December trailing bridges, 5,680 November stress corners and withdrawal of individual market inputs. Restored ceiling holds and rejected unresolved preferred claims. No promotion to reviewed findings or current price claims.

## R16-95 Installed bulk refresh verification

The [refresh command](INDEX-REFRESH.md#value-the-refreshed-statements) reproduced both four-file valuation outputs and the unchanged statement snapshots. December run 6e58aba819b1670898e42f016971e0d7dfc24dbe798839c4851da97a7e3fb9de covered 500 issuers, 370 trailing periods, 415 EPS capitalizations and 322 book anchors. Of the 117 strict annual anchors, 106 still have a selected-period anchor. Another 216 gained one. Of 322, 298 are tagged proxy including trailing estimates. No December prices. A temporary profile restriction withheld a parent proxy while preserving earnings and reversed cleanly.

The separate November 12 run a75df1d72535626ce8bfd259e6f26b13672de00f6da84cd09c473b90557b7981 linked 334 prices and returned 217 growth points and 19 intervals at 10%. The earlier assisted extensions retain 301 points and 39 intervals on their own inputs. Neither replaces the reviewed ledger. Missing market inputs suppressed dependent outputs on all 500 rows. Original coverage remains 349/450 histories, 348 preliminary EPS, 117/400 strict anchors and 2/375 reviewed comparisons. Keep #10 open.

Source and installed gates each passed 842 tests, 16 boundary, 25 planner, 16 diagnostic, two sensitivity, 53 and 65 archive and ten knowledge tests. One existing archive warning. Checked wheel contents, demo, reversal and replay. No new data provider, deployment, UI, REIT method or forecasting changes.

## R16-96 Dated market comparisons

The November 12 workstation run matched 488 distinct issuers and 405 positive earnings comparisons. Of those, 381 use the refreshed statements and 24 reproduce a complete same-session historical exception. No median substitutions. 330 have book-based anchors and 247 have growth points at 10%. These are indicative. See test_unit_and_event_holds_are_independent_of_flat_earnings and test_historical_exception_cannot_hide_losses_or_change_session. Separate December financial rows matched the previous 500 inputs.

## R16-97 Research sensitivities

The opt-in five-year case returned 234 priced fade comparisons at 10% on November 12. The 19 research rows split 2 / 1 / 16 across the three margin tiers. See test_excess_returns_fade_and_bounded_growth, test_margin_thresholds_and_history_holds and test_conditional_ceiling_never_makes_shortlist. The history comparison is directional. No changes to the default model.

## R16-98 Repeatable private refresh

[Implementation b733f85](https://github.com/prashsub/AccountingForValuation/commit/b733f859b799126ee2fb0ef8865f337aed0751a3) covers R16-96 through R16-98. The private November 12 observation run had 488 distinct prices. Of 405 comparisons, 343 used trailing measures, 18 annual, 20 annual fallbacks and 24 complete historical claims. The 330 priced anchors include 30 conditional proxies. A further prior ceiling is separate. Growth points at 8%, 10%, 12% were 269, 247 and 226. All three were available for 225. At 10%, the 500 issuer categories A through E counted 247, 24, 158, 43 and 28. The 90 directional history comparisons split 40 within and 50 above the observed pace. These figures are separate from the earlier 301 assisted point estimates and the reviewed ledger.

December 30 reproduced all 500 unpriced financial inputs with 415 positive earnings measures and 322 book anchors. The refresh detected 66 changes in filing accessions since November 12. The installed wheel, pinned private runner and unchanged replay produced the same nine artifacts and reused all 988 dated views. An isolated withdrawal suppressed dependent outputs while preserving the latest financial table. New batch transport and preflight checks used offline responses only. No live network acquisition, scheduled work, cloud, new provider, release or private evidence distribution.

Source and installed checks each passed 858 tests, plus 16 boundary, 25 planner, 16 diagnostic, two sensitivity, 53 and 65 archive and ten knowledge checks. One existing archive warning. Verified wheel contents, offline demo, reversal and replay. See test_explicit_download_and_permission_pins and test_incomplete_comparison_does_not_advance_latest. [Runbook](INDEX-INVESTMENT.md) and [ADR 030](ADR-030.md).

## R16-99 Independent investment review

R16-99 independent review, 2026-12-31. Accepted the opt-in private study on local 8668b333d35fa6689b1fba37544c153cb18387ef, tree 536dfc1fdbfef8a8bb9825abdcac6d9c7b210dec. The publisher verified the same tree at b733f859b799126ee2fb0ef8865f337aed0751a3. Planner confirmed eligibility. Withdrawal, profile, acquisition and failed-change publication issues resolved. All 205 wheel modules matched source and installation. Both full suites passed 858 tests, archives 53 and 65. Repeated private runs matched 92d93402e275801eccd674c9376a307637fdf5bfc3849231b55fd9a142ec8c37. Independent checks verified 488 dated closes, 405 comparisons including 24 prior claims, 742 repriced points across hurdles and 5,984 direct stress corners. The 19 margin candidates split 2/1/16. Three lack inversions and sixteen imply declines. Withdrawal retained standalone financials and removed market results. Acquisition tests were simulated. No approval for forecasting, trading, distribution or default policy.

## R17-04 Dated cohort followup

[Implementation 398de68](https://github.com/prashsub/AccountingForValuation/commit/398de68d1cb4933cf5f05669ecfa38026b1285ca) preserved the private November study and all 19 original candidates. Refreshed the 500 issuer financial view with the available December 30 archive. Live reading of public SEC filing tables supplied 17 dated observations from November 25 through December 18. Thirteen passed the price checks. Four were held between dividend detachment and payment and two lacked a qualifying newer observation. One post-price filing stayed separate. No synchronized current ranking. The direct SEC download failed from this workstation. The successful path used curated public filing exports and local computation, without any new price provider or scheduled acquisition.

The private brief follows all 19 businesses, including nonrecurring gains, capital allocation, cash conversion and evidence needed to reassess each case. The installed replay reproduced five artifacts. Withdrawing either approval suppressed the cohort and preserved the 500 financial rows. Source and installed suites each passed 863 tests plus 16 boundary, 25 planner, 16 diagnostic, two sensitivity, 53 and 65 archive, and ten knowledge checks with one existing archive warning. Verified packaging, demo and replay. See test_split_scales_price_book_and_earnings_together, test_baseline_date_identity_and_share_checks and test_price_and_earnings_bridge_uses_new_units. No release, distribution of results, forecast, UI or REIT expansion. Keep #10 open for its separate coverage decision.

## R17-05 Independent cohort review

2026-12-31 R17-05 independent read-only review — ACCEPT for the pinned private indicative follow-up only. Planner confirms R17-04 done and R17-05 eligible. Reviewed local a04d3b713f53011c024fd04a23869417ee36d3d0, tree 102924971fa858618394c17d89f0de2a3bc859fa, corresponding to public 398de68d1cb4933cf5f05669ecfa38026b1285ca per implementer’s tree verification. The 19 original candidates and order reconcile. Of 17 SEC receipts, four detached-dividend holds and two further issuers without observations leave 13 comparisons over eight sessions. Reconstructed all original and follow-up EPS and book inputs from archived filings. Verified split units, later-filing isolation, 57 scenarios and 33 inverse repricings, with maximum error under $3×10⁻¹⁴. Both corrected memo figures appear in text and HTML. Twenty-one focused tests passed. Source and installed logs show 863 passes each. Installed replay matched all five files, and either permission withdrawal cleared market rows while preserving identical 500-row standalone results. No remaining blocker. Scope relies on manual event and close attestations, mixed historical sessions and conditional book proxies. No live external authentication, normalized forecast, investment or wider approval.

## R17-06 Synchronized earnings tests

[Implementation 58ccf50](https://github.com/prashsub/AccountingForValuation/commit/58ccf5012adb6c990a9391d58958f9910aa57039) matches local 96ecdd901cf2d746eff959dbe5fedbd54d385cec at tree b14d4a6587d15f3389d084e0a9a839e061509b09. Reproduced the prior private run and refreshed the standalone 500-issuer view from the December 30 archive. The authorized, manually collected public session closes cover the original cohort on one date. Checked each against the following session's absolute move. Preserved distribution holds and split units. Private diagnostics distinguish identified net items, gross sensitivities and hypothetical loss costs. No provider automation, company evidence, financial default change or deployment.

Both clean source and installed runs passed 867 tests, all ten verification commands per environment and archived checks (53 and 65, with an existing pytest deprecation warning). Verified wheel contents, CLI demo, reversal and replay. Recalculated 87 scenarios, repriced 51 solutions and tested separate permission withdrawals and restoration. A later filing requires a fresh snapshot. Leave #10 open for its separate coverage decision.

## R17-07 Independent sensitivity review

2026-12-31 R17-07 independent read-only review — ACCEPT for the pinned private historical sensitivity only. Planner confirmed R17-06 complete and R17-07 eligible. Reviewed local 96ecdd901cf2d746eff959dbe5fedbd54d385cec, tree b14d4a6587d15f3389d084e0a9a839e061509b09, corresponding to public 58ccf5012adb6c990a9391d58958f9910aa57039 per implementer’s tree verification. Checked 19 December 30 closes against exact next-session changes, 15 comparisons and four dividend holds. Rebuilt EPS and book from the frozen archive and reconciled all 2,604 populated filing observations, 57 reported and 30 alternative scenarios, 51 inverse repricings within $6e-14 and all 24 pass totals. The tested view substitutes one deduction on seven priced names, retains eight reported cases and keeps three further tests on hold. No double counting. In-memory replay of the pinned wheel matched all five files. Either permission withdrawal removed all market and adjustment rows and revocation before commit stopped output. 25 focused tests passed, with 867 each in source and installed logs. No blocker. Six adjustment magnitudes tie to tags or the trailing bridge. The rest depend on manual component evidence or explicit stress assumptions. No live authentication, financial default change or investment approval.

## R17-08 Quarterly roster refresh

[Implementation a9c1a27](https://github.com/prashsub/AccountingForValuation/commit/a9c1a2716b8ce3d338ac80233b97fd0b90ffb87c) verified at the same tree as local 36fdf375393dc1a164aa3c5e291a72501f56df4d. The [quarterly workflow](INDEX-INVESTMENT.md#quarterly-full-roster-review) replays three exclusive cutoffs on the frozen 500-issuer roster. The earlier periods are retrospective. Full financial refresh and targeted dated price comparisons remain separate. Tagged items are review leads only. No automatic adjustments, recurring acquisition, forecast, REIT expansion or deployment.

Reproduced the prior private sensitivity. Confirmed all three cutoffs, a separate financial-only append, suppressed market output after withdrawal and deterministic installed replay. Both source and installed verification passed 872 tests each, all ten commands per environment and the 53 and 65 archived checks with an existing pytest warning. Verified the packaged modules and CLI demo, reversal and replay with the example inputs. No prices or issuer results published. Keep #10 open for its wider coverage decision.

## R17-09 Independent quarterly review

2026-12-31 R17-09 independent read-only review — ACCEPT for the private retrospective panel on the frozen roster. Planner confirmed eligibility. Reviewed local 36fdf375393dc1a164aa3c5e291a72501f56df4d, tree 30807031acbe179248a1dd452d7e7743b04b1572, matched by the implementer to public a9c1a2716b8ce3d338ac80233b97fd0b90ffb87c. Reconciled 1,500 dated records, 1,926 filing signals, 4,530 reported and alternative cases and 1,500 transitions. Of 234 November fade comparisons, 15 retained their tier and 219 lost coverage, with zero exits. The private wheel reproduced all 16 files byte-for-byte in memory. Missing grants withheld affected market evidence. Thirty focused tests passed and both full-suite logs show 872 passes. No blocker. Earlier periods use a later roster. Manual source authentication, new defaults and investment decisions remain outside scope.

## R17-10 Local analytical platform

Implementation `91a7d087c30fd77fe3e8ded7bd37fbf13e9ea6cf` for #10 matches local tree `2225d23e58c8557aeb410b243d18bbcb64b56aef`. Added a reusable filing projection, two price-independent method adapters, a separate dated comparison policy and 19 verified local tables. See [ADR 031](ADR-031.md) and the [operator guide](INDEX-INVESTMENT.md#local-statement-and-valuation-tables).

Nine focused tests passed. Source and isolated wheel each passed 881 tests, 16 boundary checks, 25 planner tests, 16 diagnostics, two sensitivity tests, 53 and 65 archive tests and ten knowledge tests. The longer archive has one existing pytest deprecation warning. Verified 216 package paths and wheel records, imports, dependencies, offline CLI reversals and replay. The installed three-cutoff replay reproduced the same release and strict quarterly run. Only code, tests and documentation go to the feature branch. No live acquisition, cloud execution or distribution.

## R17-11 Independent platform review

2026-12-31 · Independent read-only reviewer disposition transcribed by the implementation writer. ACCEPT `91a7d087c30fd77fe3e8ded7bd37fbf13e9ea6cf` for private indicative screening with the reviewed supplement. The implementation writer verified tree equivalence to reviewed local `7e41d75aa1db4ce09bb833995685a664bd932d56`. The reviewer reconciled all 19 tables, native observations, eligible EPS and book inputs, cover dates and evidence, method refusals and results. They replayed the reviewed December cohort, checked withdrawal guards and distribution holds, ran 39 focused tests and checked both full-suite logs. The implementation writer confirmed installed replay. No remaining blocker for this scope.

Carry checks cover known events only. A later filing can change the information set. Include the full supplemental evidence with its holds. No live authentication, investment approval or external distribution.

## R17-12 Conditional book analysis

Implementation `fe2d9b21ab9465ea979e41a73362500d0dc0170f` for #10 matches local tree `5537118a4567bb893a10cd97a3ad99659abf1522`. Added an optional earnings-only review, separate positive-book proxies, conditional ceilings, signed deficit diagnostics, dated filing checks and two analytical tables. See [ADR 032](ADR-032.md) and [operator notes](INDEX-INVESTMENT.md#optional-earnings-only-book-review).

Fourteen new tests passed. Both source and installed wheel passed 895 full tests, 16 boundary checks, 25 planner tests, 16 diagnostics, two sensitivity checks, 53 and 65 archive tests and ten knowledge checks. The longer archive retained its existing pytest deprecation warning. Verified 217 package paths, imports, dependencies, wheel records and offline CLI replay. The private three-cutoff release reproduced under the installed package. Preserved the earlier strict run, baseline valuations, market restrictions and research ranks. No new market acquisition, publication of issuer results or deployment.

## R17-13 Independent book review

2026-12-31 · Independent read-only disposition transcribed by the implementation writer. ACCEPT `fe2d9b21ab9465ea979e41a73362500d0dc0170f` for private opt-in sensitivities only. The writer verified tree equivalence to reviewed local `bd22ba473e3ea37864d1695a916a44a7c160fd3e` and confirmed installed replay. The reviewer confirmed eligibility, reconciled the dated reviews, scenario calculations, all 21 DuckDB and Parquet tables, cover evidence and permitted price links. Original tables are unchanged except for additional calendar dates. The reviewer passed 53 focused tests and checked both full-suite logs. No remaining blocker for this scope.

Consolidated ceilings require a nonnegative minority assumption. Stable average shares support only conditional ceilings. Carried prices remain indicative. The review does not authorize a new default, authenticate live sources or approve investment decisions.

## R17-14 Free Edition feasibility kit

Implementation `27ed37acd24247c7d31b8966b91efd4ca287ea04` for #8 matches local tree `b16971757271bedbd37d907490d308e8a21936e3`. Added a [Free Edition feasibility notebook and generator](../examples/serverless/README.md#free-edition-feasibility-check). The kit uses the existing public two-date fixture, inspected project wheel and synthetic Parquet. It has no workspace defaults, credentials, market results or deployment trigger.

The four kit checks and three staging checks passed. Verified all 11 generated cells compile, all three transfer file digests match, the 16 synthetic rows round-trip and a fresh offline wheel installation reproduces the full comparison twice. Both source and installed suites passed 895 tests, 16 boundary checks, 25 planner tests, 16 diagnostics, two sensitivity checks, 53 and 65 archive tests and ten knowledge checks. The longer archive has one existing pytest deprecation warning. Verified package contents, offline demo and replay.

Only local readiness is complete. M6-02 remains open for separate live evidence, including workspace authentication, domain access, file transfer, package installation, bundle validation, Delta and metric parity, Genie, draft ontology, quota and cleanup. The managed local shell cannot establish Free Edition outbound connectivity. R19 remains paused.

## R17-15 Free Edition job runner

For #8, [run the trial](../examples/serverless/README.md#one-shot-wheel-parity-trial) with an inspected, installed wheel. The offline CLI comparison, two invocations of the wheel entry point and the runner in a separate installation agreed on every field for all 16 synthetic rows across two dates, including two then five withheld. The reference ID was `d65c3c8c6e0a72793df2558413e915d3c15e43c4bb2c568ac41ce170f1b4ef57`. No financial or package changes.

All 17 targeted tests passed. Ten runner tests including `test_trial_evidence` and `test_cli_isolation` also passed against the installed package. The workspace responses in these tests were simulated. Both source and installed suites passed 895 tests each, 16 boundary checks, 25 planner tests, 16 diagnostics, two sensitivity checks, 53 and 65 archive checks (one existing deprecation warning) and ten knowledge checks. Dependency checks passed.

## M6-02 Free Edition authentication

The owner authorized a bounded Free Edition wheel trial. The managed shell could not open the workspace network connection (Windows 10013), and workstation CLI OAuth was unavailable. Resume with an interactive OAuth login to the personal Free Edition workspace and the one-shot runner. Collect the job and run IDs, full comparison, quota observations and cleanup evidence. No live deployment, parity, usage or cleanup verified. R19 remains paused.

## M6-02 Free Edition parity

On December 31, 2026 the owner ran the [one-shot trial](../examples/serverless/README.md#one-shot-wheel-parity-trial) for #8 with the runner from `2164bcce49380dd3a15c0179af4fdfb884308eb9`. Interactive CLI OAuth on the workstation succeeded. Bundle validation, schema and managed volume creation, round-trip wheel and public fixture hashes, and deployment succeeded. One unscheduled serverless job on environment 4 completed in 29.68 seconds. The installed wheel and its dependencies worked for this task. No quota interruption occurred. Remaining quota and metered usage were not measured.

A fresh local CLI calculation from the returned fixture, the original local reference and the downloaded Databricks result matched across both dates, all eight synthetic issuers, warnings, changes and withheld rows. Six values and two withholds on the first date became three values and five withholds on the second. The completion marker and content ID validated. Both result files had SHA-256 `c3e4f23c62d62b37838cfdfe9cbb8af9f0659a1721cafc6b380a14147a174961` and matched byte for byte.

The runner confirmed bundle destruction and volume and schema deletion. Job and run identifiers and outputs remain in the local trial evidence. This closes the bounded wheel trial only. Direct SEC access, production-scale ingestion, Delta writes, semantic views and Genie remain untested by this run. R19 remains paused.

## R17-16 Local valuation replay

For #8, the [installed wheel replay](INDEX-INVESTMENT.md#verify-the-shared-wheel-against-a-local-analytical-release) matched all 14 valuation fields, including holds, across three successive cutoff prefixes. The four Parquet inputs are opened before the valuation reference. The same full result was obtained on three compatible retained releases. A historical snapshot without the share date column was rejected as intended. No earlier releases were changed.

The 20 focused checks passed, including `test_cutoff_also_excludes_later_adjustments` and `test_mismatch_cannot_be_hidden_by_a_matching_row_count`. All six new tests passed in isolation against the installed package. Both full suites passed 895 tests each plus 16 boundary, 25 planner, 16 diagnostics, two sensitivity, 53 and 65 archive cases and ten knowledge checks. One existing archive deprecation warning remains. The wheel and financial methods are unchanged.

This verifies price-independent local replay only. The owner authorized the personal Free Edition workspace at zero cost, with owner-only access, persistent SEC-derived financial tables and calculated valuations, temporary staging cleanup and local-only restricted prices and market comparisons. Preserve the independent R16-04 prerequisite and the R19 hold. No company data was uploaded.

## R16-13 Award activity and withholding

For #10, run `python -I tools/award_recovery.py STORE RIGHTS FINANCIAL_ID CUTOFF SLOT` with the private store and current grants. The installed offline check reopens a pinned period, reconstructs the primary filing and separates nonvested share movements by qualified award member. Preserve the signed difference and original precision. Performance and acquisition extensions and separately presented grants are candidate explanations only. Inspect the source table before interpreting any candidate. A balance of awards is neither the share count issued nor cash settlement.

Rechecked retained original periods across the seen priority and development cases, including later filings. Pinned observations and original document references matched. The printed tables support explanations for the observed nonzero complete award rolls. Missing endpoints or activity remain unresolved. Cash paid and equity reductions differ in some periods. Keep R16-13 blocked pending gross settlement and withholding accrual evidence, class and minority ownership, compensation allocation and distribution bridges. No claim approval, forecast, inversion or review threshold changed. No new acquisition or blind testing.

Seven focused tests passed on the installed package, including `test_grant_only_line_is_never_merged_into_the_reported_balance` and `test_recheck_on_later_period_and_reversal`. Thirty focused checks and both 895-test suites passed, along with the same boundary, planner, diagnostics, sensitivity, archived and knowledge checks as R17-16. The existing archive warning remains.

## R17-17 Reproducible quarterly signal exports

For #8, a first local build from the retained archive and its cached replay produced identical Parquet contents but different release IDs. Three earnings signal CSV files inherited different column orders from new dictionaries and sorted JSON cache entries. Canonicalize only the signal columns, preserving issuer and signal row order, nulls and financial values. Old releases remain readable and unchanged. See `test_signal_artifact_does_not_depend_on_cache_key_order`.

Verified both original column orders against the installed fix. Both produced the same quarterly files and ID. Two subsequent full builds using the retained inputs and caches reproduced the reference release ID and every checksum across all 21 Parquet tables. The shared wheel replay verified all price-free valuation fields. These were repeated computations over the same retrospective filing archive. No new reporting period was acquired.

Source and installed suites passed 896 each. Both passed 16 boundary checks, 25 planner tests, 16 diagnostics, two sensitivity checks, 53 and 65 archived cases and ten knowledge checks. One existing deprecation warning remains. All 36 targeted installed checks, package inspection, dependency checks, demonstration and offline reversal passed.

The retained R16 priority and development statements were rechecked against original source facts. In the priority cohort even the number of available five-slot histories falls short of the required statement count. The frozen definition gives no interim credit to an annual filing. Keep the benchmark and R19 hold. Further work needs original ownership and settlement evidence, dated identity checks and independent review. Fresh acquisition requires the existing request ledger and a scoped grant. The detailed scorecards stay local.

## R17-18 Incorporated statements and IFRS equivalents

[ADR 033](ADR-033.md) describes the offline reader and its limits. `test_undisclosed_subtotal_separate_from_required_evidence` and `test_missing_input_and_claim_hold_are_independent` keep disclosure, missing method inputs and approval holds separate. `test_capex_components_cannot_consume_standard_facts` covers the independent review finding. After correction the reviewer accepted reader blob `9a89dc49375c27b69b668bbf2b246217487a1cd8` and confirmed component order independence.

The installed reader replayed 14 periods across four document routes using previously acquired filings. The private comparison matched 231 numeric fields, seven reviewed non-disclosures, 70 supplemental and reconciliation fields and 12 trailing amounts in four windows. Reversing extension order, serializing the manifest and repeating the installed command preserved the same output. No new requests, financial approvals, price comparisons or deployments. This adds a source path and a diagnostic, with no change to the frozen coverage result or R16 and R19 gates.

Source and installed suites passed 917 each. Both passed 16 boundary checks, 25 planner tests, 16 diagnostics, two sensitivity checks, 53 and 65 archived cases and ten knowledge checks. The existing archive deprecation warning remains. Wheel contents, dependency checks, the installed demonstration and offline reversal passed.

## R17-19 Unified quarterly statement coverage

[ADR 034](ADR-034.md) documents the optional quarterly integration and paired report. See `test_document_join_matches_both_dates_and_cutoff`, `test_platform_routes_optional_statement_config`, `test_preferred_and_participating_claims_are_not_common` and `test_different_release_inputs_or_changed_baseline_rejected`. Independent review accepted the diagnostic scope of staged implementation tree `f47bd93941adcd306fcac71787553ccdf2a4ddf6` after correcting CLI option handling and the preferred-claim filters.

Both source and installed builds produced the same unified release across 500 issuers and three cutoffs. The comparison checked all 21 original table hashes, all 416,132 selected statement lines and 9,060 valuation records. Five additional tables passed Parquet round trips. The latest snapshot added 33 numeric entries and explained seven undisclosed subtotals. No change to priced coverage, original method eligibility or growth counts. Annual sensitivities remain unpriced and separate. The foreign control matched 85 and 119 measures at two cutoffs and stayed outside the index denominator. No new acquisition, workspace deployment, R16 acceptance or change to #10 closure criteria.

Source and installed suites passed 927 each, plus 16 boundary, 25 planner, 16 diagnostic, two sensitivity, 53 and 65 archive, and ten knowledge checks each. One existing archive deprecation warning remains. All 40 targeted tests, wheel inspection, dependency checks, installed demonstration, offline reversal and three-hurdle coverage checks passed.

## R17-20 Penman applicability

[ADR 035](ADR-035.md) describes the optional companion analysis. See `test_book_route_preserves_other_holds`, `test_hurdle_grid_refuses_duplicate_or_lost_case` and `test_no_promotion_of_signed_stress`. Independent review accepted diagnostic use of implementation blob `2fbb72eccad21477a77b4a10ce932edb863f8110` and independently matched all admissible interval endpoints within 1e-12. Non-unit conversions were reviewed in code only because all affected observations have a factor of one.

The frozen 500-issuer panel yielded 98, 103 and 101 affected companies at successive cutoffs. All 906 issuer-date-hurdle cases reconciled. At the latest 10% hurdle, 31 of 47 ceilings supported existing conditional intervals, 26 of 28 deficit cases supported separate signed sensitivities, and 18 of 26 loss cases supported recovery thresholds above break-even. All 18 bound-only quotes withheld price-derived EPS thresholds. This did not add point estimates or change rankings, accounting holds, historical approvals or deployment status. Detailed rows remain local.

Source and two installed runs produced identical CSV, Parquet, summary and manifest bytes. All 26 source table hashes remained intact. Both full suites passed 942 tests each, plus 16 boundary, 25 planner, 16 diagnostic, two sensitivity, 53 and 65 archive and ten knowledge checks each. One existing archive deprecation warning remains. All 39 targeted checks, package and dependency inspection, installed demonstration and offline reversal passed.

## Independent reviews of the quarterly baseline

Two independent read-only reviewers examined local commit `576777719125f81fc2013645192967f275569593`. The published [implementation](https://github.com/prashsub/AccountingForValuation/commit/8b87bb199a1158fbfa49d6217f7c4a1c3a924893) has the same tree `f401025d6a720b9851a3aa7e75fc39c825117770`. The separate local replay reproduced the three quarterly prefixes and all 9,060 valuation rows for 500 issuers. This establishes local repeatability only.

**R16-04 remains blocked under #10.** The coverage reviewer rebuilt the four priority and development statement audits from retained filings and reproduced the saved results. The reviewer checked request order, the assisted repeat, award diagnostics and all available inversions at three hurdles. The supported calculations repriced within a cent. R16-11 still fails the original coverage requirements. Missing comparable periods and unreconciled settlement, ownership and distribution evidence prevent acceptance. Keep the original samples, annual-only diagnostics and blind results separate. Resume R16-13 with source-backed gross settlement, tax payments and payable movements. R19 remains paused.

**M11-08 acceptance withheld.** The historical reviewer checked the frozen experiment at `10310c96ec60e31b1dff65dc5e6b291a6b50985e` against the reviewed build. All 57 installed tests passed. Six intake manifests and 14 source receipts matched their digests. Four rebuilt histories matched later reports. The segregated price check refused changed terms and restored both lookups after reversal. Full document withdrawal and restoration remain unverified. Recover the original isolated wheel and receipt, replay driver, contemporaneous permissions and historical report pair or equivalent segregated replay evidence to verify the full comparison. Preserve the historical demonstrations and current refusals. No financial approvals, new acquisition or deployment.

## R16-11 Evidence ceiling

The bounded follow-up to #10 on [3aa68a2](https://github.com/prashsub/AccountingForValuation/commit/3aa68a2b4aef872a614f2912a4bda18aa7a831a9) found that even a perfect repair of every other request would leave income coverage below the original target on the retained evidence. R16-11 and R16-04 remain blocked. The original decisions and scoring rules are unchanged.

To reproduce this check, start from the pinned assisted report and the original ordered requests. For each statement, take the union of security dates missing a required interim at the cutoff and those missing a separately reported required field after the reviewed exhibit and foreign filing checks. Subtract only those distinct dates from the original denominator. Compare this optimistic limit with the rounded-up requirement. Verify that none of the excluded dates already earned completion. Keep the cases, source references and measurements private. This calculation awards no credit for untested dates.

The offline filing checks and 39 focused tests passed. The bound repeated exactly. The retained records still do not bridge award surrender costs to cash remittances. The migrated inventory lacks the original isolated wheel for M11-08. Resume historical acceptance with new admissible evidence or an independently reviewed treatment of reporting equivalence. Do not fill missing quarters, infer an undisclosed operating subtotal or change approvals from a successful replay.

## R17-21 Research pilot

The owner authorized an isolated research pilot for #8. R16 acceptance, financial refusals and the original R19 rollout hold remain unchanged. The existing installed wheel and tools/quarterly_pilot.py reproduced the three local prefixes for 500 issuers and 9,060 records. Two runs matched the complete research export. See test_pilot_rejects_missing_security_and_duplicates and test_append_is_offline_and_preserves_the_original. This uses retained inputs. It grants no new provider access.

## R17-22 Research pilot

Two local rehearsals recalculated 9,060 exact records with the installed wheel from 14 financial tables across 500 issuers. See test_market_data_and_local_answers_are_excluded and test_probe_rejects_a_success_for_another_run. The job is a separate owner-authorized pilot. Live execution and persisted readback require a new workspace receipt.

## R17-23 Research pilot

Owner approved the separate personal Free Edition research pilot, including retained financial and valuation tables. The first manual deployment reached the job but the task could not read its workspace script. The corrected deployment verified both scripts and the wheel. Both task attempts then rejected the explicit errorifexists mode during Spark Connect write planning.

On 2027-01-02 the owner ran the corrected pilot from the workstation using the deployment code at `4f0d965`. The job verified schema and row equality in both directions after Delta readback for 14 financial tables and the valuation table. The matching completion receipt confirms cleanup of that run's staging directory. Earlier failed stages are separate. The shared wheel and deployed scripts matched the source. A fresh local replay of the staged inputs matched all 9,060 records and the persisted valuation fingerprint, including withheld results, for 500 issuers on each of three dates. This verifies the price-free research pilot only. Market comparisons, live app hosting, scheduling, R16 acceptance and R19 production rollout remain outside this check.

## R17-24 Research pilot

The [quarterly research pilot](QUARTERLY-PILOT.md) has a standalone local app and a separate owner-only Site build for #8. The cached rebuild reproduced the original release and the private research file byte for byte. Node checks exercised the panel, all 4,500 company-date-hurdle views in both builds, filters, watchlist and five read-only worker tools. No market data or generated builds are included here.

Live publication remains blocked. The managed terminal could not reach the Site Git service or browser preview. Resume the same private Site from its existing identity, verify the financial-only build and audience, publish and test the live tools. The workstation disconnected before collection of the full regression and cold rebuild results. Keep the Databricks receipt and hosting checks independent of local proof. The historical acceptance results and financial holds stand.

## R17-25 Quarterly deployment repair

The ignored-directory regression failed before the fix. See test_isolated_bundle_never_deploys_below_ignored_private_directory, test_live_requires_readback_before_first_financial_copy, test_run_cannot_be_substituted_by_latest_success and test_cleanup_requires_same_release_and_idle_job. The isolated bundle verifies both scripts, the job identity and the retained wheel. Stage recovery requires a verified retry. The installed launcher reproduced all 9,060 local records across 500 issuers and three dates with the same fingerprint. Remote operations in the deployment tests are simulated. See R17-23 for live acceptance.

## R17-26 Spark Connect creation

For #8 the Delta writer uses the default fail-on-existence behavior on first creation. The append and readback paths are unchanged. test_connect_delta_writes_preserve_history failed on the previously explicit mode and now checks creation, append and same-release retries across all 15 tables with a simulated writer. An isolated local replay with the retrieved wheel matched 9,060 full records, including refusals. R17-23 requires separate live Delta confirmation.
