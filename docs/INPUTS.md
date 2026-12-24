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

## Standardized statement comparison

Use the development subset above. Install the project wheel beside the previously pinned optional EdgarTools 6.7.0 and lxml 6.2.1 reader in an offline environment. The public Python path needs no provider. For the private comparison, run these steps with the same original objects and admission reviews as the baseline. Pass the actual reviewed research options in place of RESEARCH_OPTIONS.

```text
python -I -m valuation.standardized DEVELOPMENT_MANIFEST --inputs INPUTS --out EXPORT
python -I -m valuation.earnings INPUTS DEVELOPMENT_MANIFEST INVENTORY REVIEWS RESEARCH_OPTIONS --statements EXPORT/SEAL.manifest --out NEW_PRIVATE_FOLDER
```

The exporter uses local instance, schema and available presentation, calculation, definition and label files. It checks member hashes, passes each recognized income, comprehensive, balance, cash and equity statement through generic standardization and preserves the resulting rows. Company mappings are disabled. The reader keeps native and normalized roles, statement names, line positions, periods, units, source precision, presentation signs and eligible entity fact references. Numeric cells must match upstream source values without display scaling or sign inversion. Loss of precise numeric identity, dimensions, currency or context prevents use. The exporter depends on the pinned reader's internal facts and mapping loader. Requalify these interfaces on upgrades.

The file named by the printed digest pins the population and each export. Keep the full export with its source. `measurement.records[].trial` stores the three sets of selected fields, provenance, equation residuals and economic diagnostics. The installed application uses a common selector, calendar, unit checks, equation set and calculations. A uses the original ledger plus original inventory observations. B reads provider statements independently of A values. C compares for conflicts and uses B at a match, then consults A on exceptions. The evaluation deliberately reconstructs A to measure wrong acceptances. Omit `--statements` to return to baseline.

### Portable local file contract

Use the same digest format as `valuation.history.digest` on parsed objects. The file at `SOURCE.json` uses the original selection key from `inline_inventory.key`. Bind a provider export to the correct original annual vintage even if no SEC tag appears in the supplied normalized rows. The file contains `source`, `issuer`, `accession`, `available`, `end`, `cutoff`, `version` set to `portable-1`, `provider`, `revision`, `local_only` and `metrics_allowed` both true, and `rows`. The digest-named manifest holds the same version and permissions, `population` equal to the development manifest stem and `items` mapping each source key to its file digest. These flags record verified local rights. They cannot establish those rights.

Each row supplies a canonical `field` and matching `definition` from `statement_comparison.FIELDS`, `start` (null for stocks), `end`, entity `scope`, `raw` basis, USD, shares or ratio `unit`, signed decimal string `value`, integer decimal exponent `scale`, `native` sign, `transformation` description and nonempty `refs` array of source identifiers. Native sign means the original fact polarity, before presentation negation. Align the exact accounting definition first. Keep amendments, unidentified periods, restated-only history and unresolved classes out of this single-original-accession comparison. Preserve their original files for separate selection. This contract requires a usable historical lineage and a local attestation. An arbitrary present-day flat file cannot support a historical substitution.

The [comparison](BENCHMARK.md#standardized-statement-trial) uses 47 slots. These include the original 31 annual statement inputs, three cash activity totals and thirteen additional control concepts. The additions cover liabilities plus equity, consolidated profit, outside income, the two revenue and two cost definitions, gross profit, opening and closing restricted-inclusive cash, its change and two separate exchange effect concepts. Use each component definition separately, never sum alternatives. Missing exchange effects do not imply zero. Require agreement before showing a combined subtotal. Net assets remain consolidated. Cash after investing is the sum of operating and investing cash flows, without claiming it is distributable to common holders.

## Additional annual common presentations

Add `--portable` to the development workflow. To exercise only the annual route without a market file, quarterly exports, class memo, special investment analysis, equity plan schedule or forecast thesis, use the command below with the local reader environment. It still requires pinned inputs, the original review file for the assisted rows and the existing explicit reference rates. These rates cannot affect historical EPS.

```text
python -I -m valuation.earnings INPUTS DEVELOPMENT_MANIFEST INVENTORY REVIEWS --rates 0.08 0.10 0.12 --portable --out NEW_PRIVATE_FOLDER
```

`annual_notes.portable_roles` reads the original primary table and connects the numerator to basic common earnings by an explicit role or formula. The basic and diluted weighted counts and EPS must occupy distinct verified positions. An allocation to participating securities blocks this simpler path. `common_metrics.reconcile` separately checks parent attribution, signed outside interests, the ordered denominators and basic EPS to reported precision. With a normalized export the applicable C fields must agree with the note and retain their own references. Current reporting eligibility does not establish the current share balance, a forward common claim, split continuity or future allocation. Leave the additional rows separate from existing historical calculations for baseline comparison.

The shared forecast policy validator retains the dated model's stress, rate, share, payout and input restrictions. `common_forecast.replay_legacy` exposes the original arithmetic separately. If the old method refuses a reviewed path, its identifier is unavailable and the report explains the failure. Never suppress the new method's own financial checks to make a comparison.

## Measure the development panel

Run in the installed reader environment. Supply the segregated files from the earlier steps and use paths in place of the uppercase arguments. The baseline is the immutable M13-01 report named by its digest. From the project root:

```text
python -I -m valuation.earnings INPUTS DEVELOPMENT_MANIFEST INVENTORY REVIEWS --rates 0.08 0.10 0.12 --market PERMITTED_SUBSET --operating 0.10 0.25 --quarterly FACTS SUBMISSIONS --claims CLAIMS --primary QUARTERS --thesis THESIS --demo-margin --measure --statements EXPORT/SEAL.manifest --portable --development examples/panel.csv PG 2025-12-19 2026-12-18 --baseline ORIGINAL.json --out NEW_PRIVATE_FOLDER
```

Repeat with `--replay REPORT_ID` and the same output folder. This command compares authorized local inputs only. The issuer list supplies identities, including the reserved identity. Before opening individual filings the command matches the development manifest, staged metadata and selected export to the development population. Prepare segregated inputs beforehand. No analyst memo can substitute for a source binding. A changed binding requires a separate comparison.

Omit both `--market` and the priced `--baseline` for an unpriced run. Omit `--demo-margin` to leave the policy unset. Use `development.stages` and `development.fields` for the combined result. The original counters and `measurement.totals` retain their original meanings. See [observed counts](BENCHMARK.md#development-transfer-results).

## Onboard one development company

For the Caterpillar run, use only the two entries for CAT from the development manifest with their original references. Name this smaller JSON array by its `history.digest` in the same evidence directory and retain only the matching two filing rows in a new staged `feed.json` with the original permissions. Use the inventory and reviews from the original capture. The [annual accessions](BENCHMARK.md#portable-earnings-trial) identify the two required vintages. These input files are private. No network or new mapping is needed. With the wheel and optional readers installed, replace the uppercase paths and run one command.

```text
python -I -m valuation.earnings CAT_FOLDER CAT_MANIFEST INVENTORY REVIEWS --rates 0.08 0.10 0.12 --portable --out NEW_PRIVATE_FOLDER
```

Read `rows[].additional_common` and the corresponding card. Both dates reproduce filed basic earnings. Both withhold a purchase decision. Repeating with the corresponding DHI subset returns a specific gap identifying the primary note that must establish the basic numerator and denominator. Both cases replay with `--replay REPORT_ID`. Do not add a default allocation or alter the rules for a new symbol.

## Normalized statements first

With the original segregated staged development feed, original annual manifest, matching [sealed generic export](#standardized-statement-comparison) and existing inventory, use a fresh local output directory:

```text
python -I -m valuation.statement_first INPUTS DEVELOPMENT_MANIFEST EXPORT/SEAL.manifest INVENTORY --development examples/panel.csv PG 2025-12-19 2026-12-18 --out NEW_PRIVATE_FOLDER
```

Add `--replay ID` with the printed identifier and same directory. Read the companion HTML or `statements/ID.json`. Keep both local. Return to the [full development comparison](#measure-the-development-panel) to restore the original route. Recheck permissions and the corresponding original manifests before replay. A digest checks integrity relative to a trusted capture and cannot authenticate a new provider. The optional command is limited to the pinned generic export. No new source or portable vendor export is qualified.

The selector takes native, entity-wide amounts first. Preserve the original period, scale, units, native sign, decimals, normalized role, statement context references and source digest. Require the unflipped presentation used by these selected roles. Reject other signs, conflicts and invalid scope. Check assets against the liabilities-plus-equity total and cross-check staged amounts, including consolidated equity when present. Reconcile the opening and closing inclusive cash series to both the change and component bridge. Require an explicit exchange effect. The parent-income tie requires profit less signed outside income. Only a missing parent role can trigger a targeted lookup of both profit allocations in the original equity statement. Failure leaves the parent tie unavailable. None of these outputs establishes common earnings, distributable cash, operating capital or a valuation.

## Equivalent annual comparison

Use an isolated installation, the original segregated development feed and inventory, both required review manifests and the same retained local issuer index. Prepare the generic export once using the [existing procedure](#standardized-statement-comparison). The application reads no live service. Keep generated files private.

```text
python -I -m valuation.earnings INPUTS DEVELOPMENT_MANIFEST INVENTORY REVIEWS --rates 0.08 0.10 0.12 --annual-anchors --annual-submissions SUBMISSIONS --claims CLAIMS --out ORIGINAL
python -I -m valuation.earnings INPUTS DEVELOPMENT_MANIFEST INVENTORY REVIEWS --rates 0.08 0.10 0.12 --annual-anchors --annual-submissions SUBMISSIONS --claims CLAIMS --annual-provider EXPORT/SEAL.manifest --out NORMALIZED
```

Repeat the second command with `--replay REPORT_ID`. Repeat the first command with a fresh rollback folder and compare the original JSON and HTML byte for byte. The two routes request identical fiscal outputs. Do not include the wider `--statements` field comparison, quarterly facts, a dated thesis or market inputs.

To verify exact parity, load the two private JSON files. Remove only the normalized report's `annual_provider` member at the top level and on each row from the in-memory copy. Compare the remaining objects in full. Review `annual_provider.fields` on each checked row for native role, signed observation, alternative source, independent veto and linkage through `annual_input.id`. Excluded rows never open a provider file. A permission failure rejects the requested provider route. A conflicting amount or malformed observation suppresses the affected result. Rerun the original command explicitly for rollback.

To repeat the measurement locally, count read-only file opens and file lengths under the input, manifest and object store, inventory, review, submission, class and export locations for each invocation. Keep the output and runtime trees separate. Count calls to `Ledger.reconcile` and verify the first and last output identities. Measure fresh export and annual staging in separate runs. Compare [the measured results](BENCHMARK.md#equivalent-annual-execution).
