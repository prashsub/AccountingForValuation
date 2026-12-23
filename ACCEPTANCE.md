# Acceptance and evidence

A task is done when the behavior in its [backlog row](BACKLOG.md) is demonstrated, the applicable tests pass, and the [progress log](docs/PROGRESS.md) or linked commit records reproducible evidence. A plan, simulation or test count alone cannot establish a real financial or deployment outcome.

## Public commands

Use the repository root and a Python 3.11+ environment with the project and test extra installed per [README](README.md). The example assumes that environment is active. Use a clean install after changing the package. No private dataset, contact, token or remote service is needed for the public checks.

```powershell
python tools/check_plan.py
python tools/check_plan.py --next
python -m pytest -q tools/test_check_plan.py
python -m pytest -q -ra tests
python -I -m pytest -q -ra --import-mode=importlib tests
python -m pip check
git diff --check
git diff --cached --check
```

Run the maintained independent regressions and boundary tests explicitly for evidence changes. They are already included in the application suite. The [archive](docs/reviews/e38018f/README.md) links to the original file.

```powershell
python -I -m pytest -q -ra --import-mode=importlib tests/test_afv_review.py tests/test_evidence_history.py
```

Check native command exit codes individually in PowerShell. Record failures before continuing. Never infer success from the last command in a sequence. For planner-only edits, run the planner, its tests and link checks. For code edits, run the targeted tests, source suite and corresponding independent cases. Run the full installed-wheel gate before closing M0 and after packaging, interface, persistence or milestone changes.

## M0 · Baseline and repair gate

At e38018f the 96 application tests passed. Four additional regressions failed and a 1,000-case Decimal control passed. The [repair checkpoint](docs/PROGRESS.md#m0-repair-review) at 74e7324 has 112 passing tests, including all five independent cases and eleven boundary cases. Record results on the actual checkout. Count each behavior once.

| Task | Maintained check | Evidence to close |
|---|---|---|
| M0-01 | `test_metadata_reversion_survives_reopen` | Reopening returns 3000 after 3000 → 6000 → 3000. Retain conflict quarantine and distinguish reversion from duplicate fetch. |
| M0-02 | `test_earlier_config_cutoff_preserves_latest` | Earlier ordinary config cannot replace the later assessment. No partial publication or stale alias. Explicit historical reports stay separate. |
| M0-03 | `test_reject_source_id_reuse_with_changed_share_basis` | Reusing S2 for altered economic evidence fails before D1 can apply or a pointer moves. A changed price alone remains valid. |
| M0-04 | `test_late_amended_facts_recovered_on_next_refresh` | The next ordinary refresh obtains the same five facts as a forced refresh. Earlier eligibility remains unchanged. |
| M0-05 | `test_two_year_flat_residual_closed_form` and all four repairs | All five archived cases and the full maintained suite pass. Each behavior has durable coverage under default test discovery. |

No M0 failures may reappear after closure. Keep the archive intact and the executable checks in one location. If a later approved refactor retires an internal API, document test equivalence and preserve the original baseline in Git.

## Installed-wheel and financial controls

1. Build a fresh wheel into an empty temporary folder with `python -m pip wheel . --no-deps --wheel-dir <temporary-folder>`. Inspect its file list for private data. Install the exact wheel and the declared test dependencies in a clean temporary environment. Use a populated local wheelhouse when offline.
2. Copy only `tests/` and `examples/` to a clean directory outside the source tree. From that directory use the new interpreter with `-I`, print `valuation.__file__`, verify the import is in the fresh environment and run `-I -m pytest -q -ra --import-mode=importlib tests`. Run `pip check` using that interpreter. Do not rely on an editable install or an earlier wheel.
3. Run the installed CLI's demo, earlier-cutoff example and full [four-step review and replay](docs/HANDOFF.md) in a fresh output directory. Verify prices 125 → 155 → 155 → 125 and values 150 → 150 → 131.818182 → 150 at displayed precision. Opening and restored economic IDs match. Historical replay preserves the current pointer. Compare HTML and JSON, including withheld reasons. Until M7-01 supply examples as documented. After M7-01 also run the demo in a completely empty working directory.
4. Run the repository's configured lint checks when available and record tool versions and omissions. Check staged paths, patch whitespace and secrets manually. No package upload, remote data refresh or deployment is required.

For the public model use existing tolerances and an independent calculation. On the two-year demo verify closing books 110 and 120, residuals 5 and 5, expiry 108.68 at displayed precision and central value 150. Verify timing separately because the flat identity cancels book and first-year earnings. Exercise nonzero growth, finite fade, missing or unsupported inference, repeated roots and near-convergence. Reprice valid inverse solutions within one cent per share or the existing tighter tolerance. Preserve unrounded values through the calculation.

## Milestone evidence

| Gate | Required positive evidence | Required adverse case |
|---|---|---|
| M1 | Fact-to-filing lineage, period and units, claim reconciliation and three vintage modes. Match current and prior YTD windows. | An earlier cutoff excludes later corrections. Unknown claims, mismatched dimensions, incompatible durations and unsupported financial companies explicitly withhold affected results. |
| M2 | Replay both dates, undo one decision, reconcile the closing assessment to opening plus ordered changes and disclosed residual. Include signed interactions exactly once. | Tampered data and unsupported schemas fail safely. Incomparable dates or bases retain an unexplained component. No accounting plug. |
| M3 | Compare provider outputs by identity, context, unit, period, availability, selection and reason. Document upstream version, terms, attribution, reuse decision and limitations. | A segment or later amendment cannot displace an eligible consolidated earlier fact. Synthetic tests alone cannot close the real-filing trial. |
| M4 | Use independent calculations on matched timing, discount basis, taxes, reinvestment, terminal and claim assumptions. Derive a hand-checked reference before implementation. Require agreement within one cent per share on the matched example. | Deliberately change one assumption and explain the difference. Preserve a valid forward result under failed inversion. No automatic blended target. |
| M5 | Repeated unchanged refresh reuses inputs. A quote changes assessment, a cushion changes policy, and new evidence invalidates only dependent calculations. Match CLI, HTML and JSON. | An unavailable provider, missing quote, stale filing or unsupported claim remains visible. No old result presented as fresh. |
| M6 | Match local and staged bundle results, identity, warnings and abstentions. Record environment and actual run evidence separately. | Without authorized deployment label remote parity unverified. Exercise rerun and partial-write handling locally. |
| M7 | Clean installation, empty-directory demo, documented external extension, artifact inspection, environment matrix and explicit release limits. | No private data, unreviewed redistribution, implied license change or unsupported public claim. |

## M8 Real-company validation

[Issue #1](https://github.com/prashsub/AccountingForValuation/issues/1) tracks one local experiment. Reuse the existing readers, snapshots, decision history, engines and reports. Keep the production defaults unchanged.

**M8-01 · First filing.** Choose one US operating company with a supported common claim and two consecutive filings. Start with permitted local evidence for COST or MSFT if adequate. Choose another eligible issuer if needed. Use a real raw USD close for each eligible date, identify the price basis and separate public availability from local receipt. Do not substitute a later close, silently fill missing fields or suppress a disclosure difference.

- Run a repeatable local command from source filings and dated quotes to a stored assessment. Record accession, period, source references, context, units, selections and any reviewed mappings. Distinguish reported facts, analyst adjustments and forecast assumptions. Reconcile the common equity roll, share basis and operating versus financing balances.
- Run residual operating income and independent FCFF on one explicit economic path. Reconcile enterprise to common per share. Require agreement within $0.01 for matched assumptions. Explain any deliberate mismatch separately. Show the market comparison, implied expectations where identifiable and uncertainty. Cross-check at least one result independently of engine output.

**M8-02 · Next filing.** Repeat at the second cutoff. Compare the reports in HTML and JSON. Explain the change per share from new evidence, share count, time, forecast and judgment. Show quote movement separately from intrinsic value. Disclose interactions and any unexplained remainder. Reverse an evidence-backed judgment, then restore the original economic result. Replay the first frozen assessment after ingesting the second filing and prove no later facts or decisions leaked into it.

Retain the [Reading International trial](docs/PROVIDER-TRIAL.md) as a negative control. Withhold a per-share result when class or share proof is missing. Add an original, offline synthetic regression for the same path. Only the actual two-date company run satisfies the sprint.

**Evidence** · Use one concise progress entry for both rows if convenient. Include the command with placeholder paths, public accessions, dates, test results and reconciliation or withholding outcomes. Keep contact details, raw data, private judgments, quotes and generated reports outside Git. If real evidence is unavailable, finish the independent tests, record the precise gap and leave the relevant task and issue open.

## Independent review

The implementer supplies an exact commit, comparison base, changed paths, commands, results, unresolved assumptions and migration steps. An independent reviewer rechecks the published revision and records clearance or scoped findings. Findings become new tasks or reopen the affected task with dependent state reconciled. Approval of one gate does not authorize external actions. Preserve the existing GPL license and separate data permissions.
