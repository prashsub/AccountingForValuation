# Operating-company research support

R13-02 covers the installed local ledger and the existing private watchlist. These are research capabilities. A listing match, reconciled balance sheet or eligible close alone cannot authorize valuation. The [module evidence](MODULE-RELIABILITY.md) describes the tested path. See [progress](PROGRESS.md#r13-02-supported-security-types) for the revision and checks.

| Business or security | Tested disposition | Required evidence and next action |
|---|---|---|
| Ordinary domestic common stock | **Verified with assistance** for reviewed US GAAP, USD, NYSE or Nasdaq claims | Confirm the dated cover, class and share count. Reconcile book, income, issuance, treasury movements and payout. Review subsequent events and a scoped one-year policy. The retained case reproduced a price-independent estimate and an indicative comparison. Keep the estimate if price access is lost. |
| Operating company with changed financing or ownership | **Assistance required** | A reconciled statement can survive while the model is withheld. Bridge acquisition consideration, new financing, conversion and distribution terms to the dated common claim. Recheck the forecast before comparison. |
| Bank or other business requiring regulatory capital | **Withhold industrial model** | The bank route requires common capital net of preferred and outside interests, deductions, risk-weighted assets and payout limits. Deposits and funding are operating inputs. Other regulatory regimes need separate review. |
| Holding or look-through group | **Withhold industrial model** | Trace parent debt, distributable subsidiary income, minority claims, cross-holdings and ownership dates. Eliminate overlap between a consolidated stake and its underlying operations. |
| Depositary or other nonordinary rights | **Withhold** | Obtain the effective agreement, receipt ratio, underlying shares, fees, splits, conversion, voting and distribution rights. An exchange listing or dollar price alone does not settle ownership. |
| Different reporting or trading currencies, or unsupported accounting standard | **Withhold** | Verify reporting units, accounting policy, currency pair, direction, contemporaneous FX and market session. No parity assumption or automatic IFRS conversion. |
| Loss history | **Assistance required** | Keep losses signed. The verified employee-plan treatment includes a loss year in the pooled tax calculation. Check the positive aggregate pretax denominator and effective rate. This does not establish a turnaround model. Withhold a growth premium for a nonpositive initial residual. |
| Multiple classes or competing rights | **Withhold unverified allocation** | Identify the exact class and dated count. Reconcile dividends, liquidation priority, votes, conversion and participating claims. A symbol or consolidated common balance cannot prove equivalence. |

## Where the checks apply

The original cover remains the authority for automatic dated identity. A profile can restrict a model but cannot repair missing evidence. The ledger accepts the existing private classification shape at `profiles[issuer].classification` in accounts or study settings and on a later freeze. Pass the classification again when rechecking an earlier account index. Known routes include `bank`, `holding / look-through` and `operating review`. The private watchlist uses `review.classification`. A listing can carry its own classification, claim, instrument, standard, receipt ratio and currency fields. Keep time-specific settings with each vintage. Missing metadata does not certify business type. Analysts still need to identify specialist exposures.

`onboarding.operating_gap` reuses listing and specialist checks. A restricted profile stops ordinary forecasting and records the reason while preserving the financial ID. Direct estimates, cached estimates, reports and close matching recheck embedded listing restrictions. A historical report uses its frozen classification. Re-run the study with revised settings to apply a newly discovered restriction. Inspect issues as well as statement status. Reconciled financials can have no supported estimate.

Run `python -m pytest -q tests/test_operating_scope.py tests/test_local_list.py tests/test_ledger_penman.py`. Private checks exercised retained classification leads and loss history. Adverse tests substituted incompatible metadata on disposable copies without changing the underlying financial amounts. Restoring the original scope recovered the original estimate. These checks establish refusal behavior, not specialist valuation accuracy.

## Deferred beyond V1

Separate regulatory-capital and look-through models, depositary and class allocation, foreign reporting and FX bridges, and evidence-backed turnaround policies need independent substantiation in V1.x or later. Existing R10 holds and historical denominators stand. No automated security classification, live collection, personal trial or release follows from this table.
