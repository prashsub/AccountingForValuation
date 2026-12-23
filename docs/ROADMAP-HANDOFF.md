# Roadmap implementation handoff

**Review branch** · `prashsub/AccountingForValuation` → `codex/penman-v2`. Compare with framework `c535ae7db87e8b54ee427b9242468d0fef742971`. Use `git log -1 --format=%H -- tests/test_contributor.py` to locate the M7-02 implementation checkpoint in this history. The [earlier handoff](HANDOFF.md) records pre-roadmap architecture and historical study limitations. Use [current interfaces](IMPLEMENTATION.md#incremental-roadmap-interfaces), [financial controls](METHODOLOGY.md), [decision records](ADR-003.md) and the [progress log](PROGRESS.md) for changes.

## Reproduce and challenge

The installed, offline Windows suite passed 182 cases with no skips, including the five independent and eleven boundary cases. Source also passed 182. The 12 planner checks are separate. The previous 112 are retained. Seventy new cases cover evidence, judgments, read-only histories, attribution, operating methods, incremental reports, wheel packaging and the contributor adapter. No live study refresh or cloud test was performed. See [environment matrix](../CONTRIBUTING.md#environment-and-failure-reports).

After installing with the test extra, run from the checkout.

```powershell
python tools/check_plan.py
python tools/check_plan.py --next
python -m pytest -q tools/test_check_plan.py
python -m pytest -q -ra tests
python -I -m pytest -q -ra --import-mode=importlib tests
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
| M3-01 · `957bff2..e3fb60b` | Compare cutoff, unit and context handling with `tests/test_providers.py`. M3-02 at `a9d07bd` remains blocked pending permitted real inline evidence. See [reuse](REUSE.md). |
| M4-01 to M4-03 · `a9d07bd..db963c4` | Independently verify 1750/11 before the common bridge. A one-point tail return change explains 1.053719 per diluted share. Review financing, tax, dilution and terminal alignment. |
| M5-01 and M5-02 · `db963c4..ef45554` | Review the second date for eight synthetic issuers. HOLD moves by 30 with unchanged forward value. The AMEND terminal difference and five withheld results remain visible. |
| M6-01 · `ef45554..332db06` | Check local [staged parity and failure handling](../examples/serverless/README.md). No actual workspace run, CLI validation or Delta adapter. |
| M7-01 and M7-02 · `332db06` through this checkpoint | Test the wheel from an empty directory, explicit CSV overrides and [contributor example](../examples/adapter.py). |

## Decision queue

The first actionable decision is **M1-05**. Assess the available-date rule, current and prior periods and competing claims before adopting any new defaults. M2-04 depends on that review, then M4-04 depends on M2-04. Independently, a permitted real filing and amendment with context data would allow M3-02 to be reopened and later reviewed under M3-03. M5-03 needs both the method and provider decisions. M7-03 is a later local checklist contingent on M5-03. The owner retains M6-02 and M7-04.

The examples are deliberately bounded. The existing SEC scanner has no new broad classification authority. The adapters require complete supplied evidence and explicit mappings. The new calculation paths are independently testable, with no automatic end-to-end conversion from a live filing to a reviewed classification. The two-date attribution and periodic comparison use different timing assumptions. The staged harness establishes local equivalence only. Older strict snapshots require their matching implementation. No stored data migration is required.
