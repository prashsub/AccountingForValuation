# R13-01 · Local module reliability

Start from the [accepted R12 build](reviews/27ba4c8/README.md). The [progress record](PROGRESS.md#r13-01-module-reliability) identifies the tested revision. The contracts below apply to the local ledger path on that revision. Personal testing, cloud execution and release approval remain separate.

## Installed verification

Use an isolated Python environment as described in the [installed controls](../ACCEPTANCE.md#installed-wheel-and-financial-controls). Install the optional filings parser for real originals. Deny networking during replay. Work in a disposable copy under current permissions. The names below stand for private inputs from the [replay guide](FINANCIAL-REPLAY.md). Use a fresh copy for first-pass measurement. Seed only verified originals, receipts and their capture indexes. Keep prices outside the store until the estimate is frozen.

```text
python tools/check_plan.py
python -m pytest -q tests/test_financial_store.py tests/test_ledger_intake.py tests/test_ledger_metrics.py tests/test_watch_transfer.py
python -I -m valuation.ledger_cli study --offline --config automatic.json --store trial
python -I -m valuation.ledger_cli study --offline --config assisted.json --store trial
python -I -m valuation.ledger_cli read --offline --config reader.json --store trial
python -I -m valuation.ledger_cli price --offline --config permitted-close.json --store trial
python -I -m valuation.ledger_cli report --offline --config comparison.json --store trial
```

Reopen each authorized snapshot in a separate process without the valuation module. Repeat study with unchanged inputs, one ticker and the full queue. Compare the content, not execution times. Private scripts, configuration, measurements, receipts, decision IDs and results stay outside Git.

| Boundary and versions | Expected behavior | Observed result and recovery |
|---|---|---|
| Listing and originals · `intake-1`, `manifest-1`, `receipt-1` | A directory is only a lead. Join the cover title, venue and symbol to one issuer and period. A response from another filing must fail. | Dated bindings reproduced at both cutoffs. Checked the interrupted request journal. On a copy, restored the pending original after losing the receipt and pointer. Recreated identical bytes and ID. Wrong primary, wrong accession, future date and revoked rights failed closed. |
| Extract and map · `primary-2` → `inventory-1` → `gaap-primary-4` | Keep the filing locator, context, axes, unit, scale and precision. Change one accession version without redownloading. | A parser version probe ran that observation, mapping and dependent financial stage. A mapping probe skipped extraction. Neither changed unrelated roles. Restoring the keys hit the earlier versions. These probes test invalidation, not alternative parser economics. |
| Accounts · `period-4` or `component-1` → `statements-1` | Reconcile reported common claims with explicit decisions or retain a partial record. | Checked equity, OCI, shares, treasury or plan movements and distributions. Read complete and partial records without Penman. Reversing a decision returned the unassisted record. Changed evidence and later filings did not inherit the original treatment. Reinstatement returned the same financial ID. |
| Estimate · `standalone-1` policy, `vesting-2` implementation for the plan treatment → `forward-1` | Start without a price. Recheck signed income, debt, tax, replacement, dated book and share basis. | Reproduced the accepted forecast, anchors and financial IDs. Unreviewed economic changes withheld the estimate while retaining statements. |
| Market · `prior-close-1` → `comparison-1` | Bind only after freeze. Check security, session, distribution and rights. | Rechecked retained indicative Tier B evidence, independent residual growth, cent repricing, funding and finite crossing bounds. The origin can use exceptional pricing. Revocation removed the comparison. Restoring permission recovered the exact earlier report. |
| Presentation · `accounts-1`, `frozen-1` → `ledger-review-1` | Keep unresolved rows. No duplicate facts, repeat decisions or hidden changes in batch. | Reproduced single and batch rows, prior vintages, embedded HTML payloads and JSON. Repeated valid decisions required no reentry. Rights checks still read ancestors and validate originals. |

### Two defects reproduced

The old component path ran every normalization before asking the cache. A hit therefore understated work. The repaired path keys the lookup by ordered input versions, dated identity and decision after admission and event checks. It verifies the original output-bound signature on read. A pre-existing snapshot can require one pass to add the index. The next identical pass skipped normalization. Discard the disposable index or use the old reader on the original store for rollback. No financial record migration is needed.

The comparison reader accepted a USD unit paired with an explicit conflicting currency. It now rejects incompatible dimensions before returning rows. Old rows without a separate currency field retain the existing unit convention.

## Dimensional contract

Call `valuation.ledger_metrics.project(db, frozen_row, quote_pointer)` at read time. Use a verified `frozen-1` row and an optional pointer containing comparison ID and vintage. The result is an in-memory `ledger-metrics-1` view. Reproject after any permission change. Previously exported private material must be handled separately under its retention terms.

* The assessment identifies the frozen request and visible comparison. The issuer is the reporting entity. Security is a dated claim key. The symbol is an alias. An unresolved request retains its gap without a fabricated claim.
* `facts` uses the original fact ID from document digest, ordinal, concept, context and unit. Follow the receipt to the filing vintage. Context carries entity, period and dimensions. The row retains scale, precision and locator. These issuer observations can support several claims.
* `measures` keys include snapshot, issuer, security, cutoff, metric version, period, unit, currency, scenario, method and dependent estimate or comparison IDs. The snapshot binds decisions and mappings. The estimate binds the explicit assumption set. The assessment provides run context. Reuse unchanged financial measures across price revisions.
* `links` is a distinct evidence bridge. `contributions` groups equivalent locators by fiscal role and mapping ID. Each signed role enters once. Never add alternative facts or multiply amounts by the number of links. Follow the estimate and snapshot parents for model inputs and the separate decision trail. There is no assertion that every reported field directly enters a forecast.
* `sources` keys a permitted market observation by receipt. `quotes` binds the comparison to those receipts. Keep observation time separate from the close session. Do not join prices by ticker alone.
* Use `metric_view.comparison` for one metric and hurdle at a time and `metric_view.trace` for drill-down. The projection supports selection, comparison and distinct coverage counts. Never total balances over time, mixed currencies, overlapping flows, rates, prices or per-share results. Count one eligible claim and cutoff before joining evidence. Preserve unavailable denominators.

| Metric in `metrics-1` | Scope, time and sign |
|---|---|
| income, book | Signed annual parent income and period-end parent equity in USD. The projection requires reconciled accounts. Partial reported values remain readable in the snapshot. |
| trailing | Annual income plus current year-to-date less the comparable prior span, once per role in USD. |
| owner | One conditional forward year of common earnings including net replacement, in USD. |
| anchor | Dated level-residual value per common share at the specified equity hurdle. |
| price, gap | Matched raw USD close per share and price less dated anchor. A positive gap is a premium. |
| growth | Annual perpetual residual earnings growth implied after year one, a decimal rate. Invalid inversions retain their reason. |

A missing value stays null with reasons. A missing model creates no hurdle cases. A revoked quote removes its sources and leaves the financials and forecast usable. A revoked filing blocks dependent drill-down. These checks do not establish warehouse authorization, hosted parity or an investment conclusion.

## Coverage and effort

The frozen R12 attempts, exclusions, matched controls and original cutoffs remain fixed. The first pass and assisted run matched their corresponding accepted reports. No additional source was requested. No new coverage is claimed. Dated identity, reconciliation and valuation remain below target. Fiscal selection can succeed before a complete original package or an ownership bridge exists. Missing documents, ambiguous claims and unreviewed events remain actionable gaps. Original manual effort is partly unknown. Recorded first submissions to a fresh copy measure replayed IDs, not new analyst labor.
