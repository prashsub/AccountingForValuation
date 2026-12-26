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
