# Evidence used by the development comparison

This is the [ADR 010](ADR-010.md) measurement dictionary for the private annual workflow. Read [the frozen methodology](METHODOLOGY.md#frozen-common-attribution) for the distinction between identities, judgments and unsupported claims. The unit of measurement is a field at one issuer, cutoff and use. The same field can be tied for an annual statement and unusable for a forecast. Never add rates across uses.

Run the [thesis command](BENCHMARK.md#dated-forecast-trial) with `--measure`, the two-date **development-only** digest manifest, its matching staged feed and, where authorized, a matching market subset. Use a fresh output folder. A manifest indexes the original private objects. Select by the predeclared development identities before opening any packages. Keep only those same identities in any normalized input. Never use a combined vendor export containing the reserved issuer. The filing chain, eligibility cutoff, inventory hash, staged document, source review and issuer must match. A change requires a separate measurement. Retain the original report and wheel for rollback.

## How to read the ledger

Each private `measurement.records` row binds the issuer, date and staged scope. Its `fields` entries carry a use, name, state, check result, gap class and applicable source ordinals. Resolve those ordinals in the pinned inventory at that accession. Composite evidence, source IDs and assumptions remain in the corresponding research row. `valuation/field_audit.py` aggregates each use once. Duplicate fields fail. A positive statement control means at least one listed equation ties at the filed precision. It cannot certify all related equations, a valuation or the mapping by itself.

- Direct and derived are staged candidates. Zero requires an explicit source value or evidenced calculation. Nil is an empty source observation. Absent means no accepted matching observation, without claiming the issuer omitted it.
- Conflicting alternatives require resolution. Unsupported includes an unresolved transformation or downstream gate. Restricted requires permission. Only proven inapplicability leaves the denominator. An unresolved conditional requirement stays in.
- Historical availability uses the original annual accession and eligibility on or before the cutoff. The filing may be captured later. An amendment or current restatement is never substituted silently. Source chronology and units are universal requirements.
- Gap classes describe the immediate failed check. Access, vintage, source, mapping, accounting, claim, method and price are distinct. The counts include cascading dependencies, not independent defects. Null active time means unmeasured. A source pick, manual mapping, analyst scope, judgment or thesis counts as assistance.

## Source fields

Unless specified otherwise, amounts below are USD in base units. Annual flows cover the exact selected fiscal year. Closing balances are fiscal year end, opening balances the preceding day before fiscal start. `valuation/annual_adapter.py` gives the original tags in `DIRECT` and dimension logic in `Ledger`. `annual_notes.py` binds EPS roles. `annual_feed.py` and `claims.py` govern the stricter operating trial.

| Fields | Scope, evidence and check | Consequence of a gap |
|---|---|---|
| assets, liabilities, total_equity | Consolidated balance sheet at close. Assets less liabilities equals total equity including outside holders. | Lose balance tie and original operating admission. |
| minority, book, opening, preferred | Outside ownership and parent book including preferred at close. Total less minority ties to parent. Compare opening parent plus signed movements to closing book. Check preferred allocation separately. | No inferred common balance from parent equity alone. |
| opening_shares, shares, issued_shares, repurchased_shares, split | Common shares in units, opening and closing stocks plus gross annual delivery less gross retirements. Split is the dimensionless reviewed factor for the same class. | Withhold a dependent per-share denominator. Do not replace gross flows with their difference. |
| basic, diluted, income, net | Weighted shares in units, annual common basic numerator and parent net income in USD. Verify net less applicable allocations, EPS rounding and quarter/annual roles. | No basic presentation or extrapolation through an unresolved claim. |
| comprehensive, oci, issues, dividends, buybacks, direct | Parent net plus other comprehensive income. Equity roll adds issuance proceeds and other direct effects, subtracts declarations and retirement cost. Cash paid is a separate observation. | Lose the applicable roll, even when a simpler statement total is available. |
| pretax, tax, operating | Annual continuing pretax income and tax against consolidated profit, then attribution. Operating profit requires separately supported classifications. | No unbridged after-tax operating earnings. |
| cash, investments, current, debt, payable | Closing cash, short-term investments, current and noncurrent long debt, distribution payable. Review restrictions and unrecognized claims separately. | No automatic excess liquidity or unencumbered operating capital. |
| lease, lease_inside, lease_outside | Annual finance interest and conditional components within and outside operating profit. Require disjoint locations summing to interest. | No point classification from an aggregate. |
| Cash flows · operating, investing, financing | Signed consolidated annual totals from the three NetCashProvidedByUsedIn activity tags. Distinct from operating profit. Compare with changes in cash including restrictions and exchange effects when available. | Baseline diagnostics only. An isolated label or cash total earns no reconciliation credit. |

## Dependent uses

| Use | Required evidence and measurement boundary |
|---|---|
| Basic EPS | Common numerator in USD, weighted basic and diluted counts, basic EPS in USD per share and applicable allocation in USD. Credit after source and rounded statement tie. |
| Common rights | Opening and closing parent amounts attributable to common, plus the supporting rights review. A historical allocation does not determine future eligibility. |
| Capitalization | Annual parent and common flows, closing shares, split and explicit annual equity hurdle vector. Only the repeated earnings reference uses this shortcut. |
| Quarter bridge | Comparable current and prior fiscal quarters and annual amount, trailing common flow, interim book and ending share count. Credit only after the primary tie for the complete window. |
| Equity forecast | Reported inputs in the source table and the [input groups](METHODOLOGY.md#frozen-common-attribution). Cover count and stock are shares. Stub length is days. Unit cost is USD per share. Quarterly core and investment adjustments are USD. The elected adjusted trailing anchor and new financing schedule are conditional. Awards, policies, economics, dated evidence, judgments, assumption and forecast identities are checked bundles. Count each once after conditional model admission. |
| Annual operating | Whole admitted annual snapshot, including claim, denominator, lease locations and capital identity. Reuse the same fields for matched residual operating income and FCFF. Explicit operating hurdle, taxes, expected return, reinvestment and terminal assumptions remain method choices, never reused as equity rates. Unsupported snapshots produce neither engine result. |
| Required EPS | Security and common claim, currency, split basis, close session, raw authorized USD close and annual equity rate vector. Price times hurdle is an annual per-share requirement. Implied residual growth and implied return in the separate two-year model require dated book, first two annual common forecasts, positive price and the other rate or growth assumption, with a unique repricing solution. No such two-year inversion is inferred from the EPS comparison. |
| Entry | Matched authorized close, three positive ordered forward estimates and explicit policy fraction. An available test margin alone never counts as a decision. The optional [competition challenge](METHODOLOGY.md#competition-and-reinvestment-challenge) consumes already frozen paths and adds no required provider field. |

A separate historical case, public scenario exercises and the original watch demo do not enlarge this fixed population. See [the benchmark](BENCHMARK.md) for their separate controls.
