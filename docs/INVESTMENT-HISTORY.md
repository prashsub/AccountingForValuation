# Revisit a saved investment assessment

Use the installed ledger with an authorized local copy of the [financial store](FINANCIAL-REPLAY.md). This is a retrospective comparison. A historical cutoff limits the information available to the calculation. It does not prove that an investor wrote down a thesis on that day. The [support table](SUPPORT.md) still applies.

## Reopen and link

Use private JSON objects for these commands. Keep the store, settings, originals, receipts and rendered copies outside source control. Start with an existing [frozen study and permitted comparison](MODULE-RELIABILITY.md#installed-verification).

1. In `opening.json` set `rights` to the current grant file path, `frozen` to the frozen batch digest, `symbol` to the exact input string and `cutoff` to its ISO date. For a priced assessment copy only `comparison` and `vintage` from the saved estimate's quote pointer into `quote`. Omit that object for an unpriced opening. A requested comparison must verify on creation.
2. Read the returned `visit`. In `linked.json` select the later frozen row with its own cutoff and add `prior` equal to that visit ID. The later filing must have become available after the original cutoff. Use its own verified quote pointer if supported. Never copy the earlier quote forward.
3. To revisit either endpoint, supply only `rights` and `replay` set to its visit ID in `replay.json`. Use a separate invocation for each. No acquisition or new forecast runs during these reads.

```text
python -I -m valuation.ledger_cli history --offline --store trial --config opening.json
python -I -m valuation.ledger_cli history --offline --store trial --config linked.json
python -I -m valuation.ledger_cli history --offline --store trial --config replay.json
```

`visits/<visit>.json` is a content-addressed `visit-1` pointer. The returned `report` selects `history/<report>/review.json` and `review.html`. Both contain the same `investment-history-1` data. Each link shows the selected row and its immediate predecessor. No existing record is migrated. To undo a selection, reopen the original visit. To change an assumption, freeze a new estimate separately and create a new visit.

Current permissions apply every time. A withdrawn market grant removes the market projection on replay while preserving the estimate. Restoring permission and the same bytes restores the same report ID. Missing financial access blocks the view. Treat previously exported pages as sensitive static copies. Revocation cannot erase an existing export.

## Read the comparison

| Investor question | Evidence | Boundary |
|---|---|---|
| What is the business worth under the stated assumptions? | Original model, horizon, dated share basis, normalization, replacement, hurdles and level residual earnings anchors | Conditional one-year assumptions. A partial later filing cannot refresh the estimate. |
| What price is being compared? | Matched session, raw USD close, evidence tier and dated security | Historical receipt vintage is distinct from the information cutoff. An indicative origin remains indicative. |
| What growth does that price require? | Original implied perpetual residual earnings growth at each hurdle with independent cent repricing in verification | The growth requirement applies after year one. Sales growth cannot validate it. |
| Can the business sustain it? | Operating margin, investment intensity, funding before financing, reported return and incremental parent proxy | A cash shortfall challenges persistence. Tax, nonoperating income and ownership changes limit the return inference. |
| What changed? | Reported periods, decision IDs, share and equity movement, forecast revisions and matched market changes | The verified pair supports later reported observations. A later valuation, price movement and common incremental return remain unproved. |

`realized.py` uses annual plus current year to date less prior year to date. It checks primary lineage, source versions, filing availability, exact spans, opening mapping, comparative amounts, consistent investment tags and unambiguous units. Each fact points back to its inventory. An unresolved amendment or changed opening vintage blocks the affected comparison. The supported path uses adjacent matched fiscal anniversaries and US GAAP parent amounts in USD.

Only sales and operating profit are compared with original assumptions over the identical horizon. Parent net income includes actual financing and compensation. The original owner estimate includes normalization and hypothetical replacement. Their difference cannot be reported as an owner forecast error. Change in parent income divided by a positive change in opening parent equity is a proxy. Reported net share movement cannot identify gross transactions. Missing component disclosures leave the remainder unknown.

`investment_history.revisions` keeps forward changes separate. At a common hurdle `r` the level total anchor moves by the change in forward earnings divided by `r`, plus any residual. With compatible entitlement, split evidence and both prices, substitute earnings, shares and then the timing factor in `earnings × factor / (r × shares)`. Show the unexplained difference against the dated anchors. Price change less anchor change gives the change in premium. These are arithmetic contributions, without causal attribution. The unchanged-endpoint control checks the identity. A live pair of distinct eligible repriced forecasts remains unverified.

## Review evidence

Run `python -m pytest -q tests/test_investment_history.py` for public integrity and refusal checks. The [progress entry](PROGRESS.md#r14-01-investment-history) describes separate installed, original-document and browser checks. Reproducing private results requires the authorized store. No historical price, holding or receipt is distributed. Preserve the [R14 review](reviews/890c1fb/README.md) as a local baseline. The [product plan](../ROADMAP.md#v1-shipping-plan) sets the next scope freeze after integrated validation.

## Two dated assisted reviews

The original R14 history above retains its refusal. The opt-in `afv_financials --pair` path uses a different, previously supported pair of one-year research profiles. It does not upgrade archived intake decisions, resolve withheld instruments, replace a prior valuation or grant purchase authority. See also the [same-snapshot audit](METHOD-AUDIT.md).

Install the wheel with the `filings` extra. From an authorized offline workspace with the original profiles and receipts, use the following command with private values. Omit `--prices` for the financial comparison alone.

```text
afv_financials --config CONFIG --run RUN_ID --ticker SYMBOL --pair EARLIER LATER --output DIRECTORY --prices PRICE_CONFIG
```

- `CONFIG` contains the financial archive `store` and `rights` plus `growth`, a path to the private settings for `earnings_power.build`. Use ISO dates and the immutable run ID indexing both covers. Use absolute paths or keep the original working directory.
- Reuse the exact dated `profiles` and `persistence`, annual settings, manifest, reviews, inventory, terms, facts, submissions, interim captures and quarter store. Supply `events` pointing to the pinned event decisions with the original source tree. Keep `market` and `bulk_close` outside this file.
- A missing primary remains unverified. A narrow assisted sensitivity can use an explicit `boundary` entry for a quarter-end governance disclosure. Map the affected date to a content-addressed `boundary-event-1` record. Bind the security, date, full filing row, original forecast digest, catalog and cover receipts, interim accession, common EPS role and proxy digest. The proxy must support the departure, deferral terms, individual period credit and potentially distributable shares. Preserve the scope and invalidation conditions. No default, automatic assignment or claim of event completeness follows. Reopen on contradictory evidence, changed rights, new primary or changed forecast. A complete event disposition still needs the original filing. Without the required corroboration withhold the pair.
- `PRICE_CONFIG` supplies the separate `bulk_close` policy, root, index and origin grants, issuer permissions and original `market` pointer. This demonstration requires Tier A corroboration, unchanged entitlement and agreement with the original observation on raw close, security, session, currency and split. Missing permissions leave financial work available. This narrower filter leaves other paths' source policies unchanged.

### Reconstruction and economic limits

`paired_review.py` uses the pinned run's submissions receipt to verify the exact catalog bytes. Observation vintage documents retrospective coverage. Filing availability determines what enters each reconstruction. Match annual and quarterly titles, venue, issuer and symbol, check dated charter and bylaw references and compare the original primary with the separately archived one. Only the host path of a trailing empty script may rotate. Reject unresolved rights or restatement codes even with whitespace. Recheck affirmative disclosures against the source documents. The proxy cannot identify every term of an absent filing. Stress potential deferred delivery separately from later cover counts, without adding period credits twice. Neither sensitivity bounds unknown obligations.

Freeze each unpriced case to `forward`. Store source support in `financial` and bind both IDs to the versioned method, assumptions, forecast and anchors in `reviews`. Compare adjacent interim anniversaries, opening book, repeated flows, forecast span, instrument and split basis before opening prices. Distinguish comparative note revisions from equity declarations and exclude dividends already deducted from book. Challenge subsequent borrowing with separate idle-cash and reserve-income cases, including the stub and next year. Those estimates depend on reset and deployment assumptions and are outside the historical forecasts.

For hurdle `r`, book `B`, one-year earnings `E`, shares `N` and carry `F = (1+r)^(days/365)`, the dated level anchor here is `F E / (r N)`. Given compatible ex-distribution price `P`, perpetual residual growth is `r − (E − r B) / (P N / F − B)` in the admissible domain. The payout route checks repricing. A change in total residual earnings requires new investment times the incremental return above the hurdle. Finite duration counts annual increases before leveling off. A limiting value below price differs from exhausting the search. Compare the required return on retention with historical recasts and cash funding. Book retention is not cash available after investment.

Only identical-horizon sales and operating income are scored against subsequent reports. The premium bridge substitutes reported trailing earnings, carry and tax resets, replacement volume then rate, shares and elapsed days. Interactions follow substitution order. Show both anchor and premium residuals. The report directory is the returned digest under `DIRECTORY`. `review.html` embeds `review.json` and works offline. Keep the whole directory private. Repeat into a fresh directory and compare IDs and bytes. Public guard tests are in `tests/test_paired_review.py`.
