# Current implementation

This is one Python distribution, `accounting-for-valuation`, with a `valuation` console command. Its entry point is `valuation.cli:main`. Python 3.11 or newer supplies TOML parsing. The runtime adds DuckDB and tzdata. Setuptools builds the package and pytest runs the synthetic suite. The wheel includes two public CSVs for `demo` and a second entry point `afv_stage` for staged comparisons. Other examples, tests, docs and diagnostic scripts remain checkout resources.

## Execution paths

```mermaid
flowchart TD
    CLI["cli.py · parse arguments, TOML and CSV"]
    CLI -->|demo or scan| Screen["screen.py · scenarios, eligibility and comparison"]
    CLI -->|refresh| SEC["sec.py · issuer and date selection"]
    CLI -->|explain| DB[("DuckDB history")]
    CLI -->|scan with decisions or replay| Review["review.py · capture or validate snapshot"]
    SEC --> Edgar["edgar.py · submissions and Company Facts"]
    Edgar --> DB
    SEC --> Interim["interim.py · comparable flows"]
    SEC --> Research["research.py · statement checks and dated forecast"]
    SEC --> Accounting["accounting.py · roll-forward and operating calculations"]
    Research --> Bridge["bridge.py · earnings scenarios, reversals and fade"]
    Research --> Screen
    Bridge --> Screen
    Review --> Decisions["decisions.py · source and ledger checks"]
    Review --> Attribution["attribution.py · ordered changes"]
    Decisions --> Screen
    Attribution --> Screen
    Review --> Store[("JSON snapshots and latest pointer")]
    Screen --> Sessions["sessions.py · eligible closes"]
    CLI -->|compare| Periodic["periodic.py · two-date comparison"]
    Stage["staging.py · wheel task"] --> Periodic
    Periodic --> Watch["watchlist.py · per-issuer refresh"]
    Watch --> Rec["reconciliation.py · common claim"]
    Rec --> Cash["cashflow.py · operating methods"]
    Cash --> Accounting
    Screen --> Engines["engines.py · grid, inversion and policy"]
    Watch --> Engines
    Engines --> Model["model.py · annual projection and inverse growth"]
    Engines --> Returns["returns.py · inverse return"]
    Returns --> Model
    Accounting --> Model
    CLI --> History["history.py · run and forecast identity"]
    SEC --> History
    History --> DB
    CLI --> Report["report.py and evidence.py · HTML"]
    Review --> Report
    CLI --> JSON["JSON exports"]
    Review --> JSON
```

Arrows show calls or data access. The diagram omits helper imports. For example, `review.py` uses hashing from `history.py` but never opens the legacy database. `sec.refresh` imports the CLI CSV reader locally. `history.record` locally imports `bridge.since_previous` for an eligible historical comparison. These reverse dependencies matter when extracting interfaces.

## Repository map

| Location | Responsibility |
|---|---|
| `pyproject.toml`, `valuation/__init__.py` | Packaging, version, CLI entry point, runtime and test extras |
| `valuation/cli.py` | Arguments, mode selection, input files, output directory, report export and exit status |
| `valuation/edgar.py`, `interim.py`, `sec.py` | Transport and cache, mapping, period matching, fiscal reference, SEC eligibility and per-issuer orchestration |
| `valuation/research.py`, `bridge.py` | Private study evidence checks, dated earnings proxy, scenario steps, undo records and historical comparison |
| `valuation/model.py`, `returns.py`, `accounting.py` | Immutable projection results, inverse calculations, financing identities, operating values and common-equity reconciliation |
| `valuation/screen.py`, `sessions.py` | Policy grid, quote selection, eligibility, review flags and bounded calendar |
| `valuation/history.py` | Connection, tables, JSON encoding, fingerprints, run changes and latest pointers |
| `valuation/decisions.py`, `review.py`, `attribution.py` | Synthetic decision validation, frozen assessments, stored replay and counterfactual comparison |
| `valuation/report.py`, `evidence.py` | Local HTML, filtering, sorting, report tables, evidence links and explanations |
| `examples/`, `tests/` | Input contracts and synthetic regressions. Tests read examples relative to the working directory. |
| `tools/` | Manual pilot fetch and check, private research checks, independent Decimal audit and optional Playwright layout check |
| `docs/` | Review, operational boundaries, methodology and design evidence |
| `Valuation.ipynb`, `spark_based/` | Legacy work. No dependency from the Python application. |

## Interfaces and data flow

Run `valuation --help` for syntax. Paths resolve from the current directory. `--out` selects an isolated workspace. There is no server, provider registry, migration service or job scheduler.

| Interface | Inputs | Result and behavior |
|---|---|---|
| `demo` or `scan` | Synthetic watchlist and quote CSV, optional policy TOML | Forecast cache, ordinary run and `watchlist.html/json` under `private/demo` by default |
| `refresh` | Required TOML issuers, SEC network or offline inputs, optional private prices and statement references | Fiscal evidence or conditional historical study under `private/live`. Can also write a statement difference file. |
| `explain SECURITY` | Matching output directory and latest lookup key | Outstanding failed attempt if present, otherwise the last completed ordinary row, printed as JSON |
| `scan --decisions FILE` | Extended synthetic CSV and append-only decision JSON | `review.html/json`, snapshot directory and pointer under `private/reviewed` by default |
| `replay RUN_ID` | Stored synthetic assessment and matching code | `stored-<id>.html/json` without replacing latest |
| `--as-of YYYY-MM-DD` on scan or refresh | Supplied inputs and current policy at the requested cutoff | Ordinary `replay.html/json` or decision `historical.html/json`. No new latest assessment. Imports and forecast caching can still write. |

1. **Inputs.** Ordinary synthetic rows provide book and two annual earnings and payout pairs. Decision rows add availability, source, common claim, ending and diluted shares, and dated other-claim evidence. [Filing rules](FILINGS.md) describe the separate SEC path.
2. **Normalization.** The direct SEC adapter constructs accession dictionaries and fact lists. Each observation retains native units, dates and tag. The annual selector creates a field map with provenance. Interim matching builds trailing income. Private statement references cross-check source values and carry reviewed movements. These dictionaries do not form a universal statement schema.
3. **Forecast.** Synthetic paths are explicit. An eligible annual issuer can receive a three-ROE median reference. Configured historical studies use a constant two-year run rate, dated equity estimate and ordinary distributions. Price is outside the forward projection inputs.
4. **Valuation.** `model.project(book, flows, rate, growth=0, expire=False)` returns a frozen Projection with Year records and both value identities. `model.implied` solves growth from that projection. `returns.implied_return` takes exactly two pairs. `accounting.operations`, `operating_value` and `bridge` are callable helpers for classified inputs. See [equations](METHODOLOGY.md).
5. **Assessment and reporting.** `screen.scenarios` builds the grid, central flat projection and expiry comparison. `price_result` attaches inverse results and classification. Reports render the same row dictionaries exported to JSON with display rounding. The synthetic decision JSON wraps rows with the manifest and run ID. HTML is a selected view of that data.

## Persistence and replay

`history.duckdb` stores JSON strings and keys. `filings(cik, acc, version, stamp, body)` retains versions by issuer and accession with UTC ingestion time. A conflicting populated fact set for the same mapping and accession triggers review. `forecasts(id, body)` caches projections separately from prices. `runs(id, body)` holds prior ordinary assessments. `latest(key, id)` is mutable. A changed row hashes its economic and contextual inputs plus model revision, then derives its run ID with the previous run ID. Unchanged input reuses the prior row. A synthetic and SEC run can share a symbol key, so use distinct directories.

[ADR 001](ADR-001.md) describes the additive `filing_selections`, `amendment_checks` and `last_failure` tables. Ordinary runs preflight every key before ingestion and again before moving assessment pointers together. Backward cutoffs require an explicit reconstruction. A failed SEC batch writes `failed.html` and `failed.json` instead of overwriting the current reports. Inspect the command exit status and the failing symbol with `explain`. A later successful attempt clears its failure pointer. Files from earlier attempts may remain on disk.

The decision path snapshots file text, hashes, read times, scenario, policy, cutoff, assumptions, package and source revision. It hashes the manifest and results together. Ordered supersession preserves earlier rows. Replay checks the selected snapshot and immediate predecessor, recalculates and compares the encoded rows. A fresh cutoff recalculates from supplied files. These modes answer different questions. See [the decision contract](REVIEW.md).

The ordinary history and decision store have different identity rules. Snapshot timestamps can yield different run IDs despite identical economics. A local single-writer lock and atomic replacements protect individual review files. They do not provide transactional publication across the whole directory. A crash can leave a stale lock. Local hashes detect change but cannot authenticate a reviewer.

## Extension pressure

The grid and review cushion are configurable through `[policy]`. Source tags, annual timing, normalization rule families, the quote format and session closures are code-defined. Adding a provider today affects extraction, fact shape, statement matching and evidence links. A second engine would encounter `Projection` fields embedded in rendering, cache keys, attribution and inverse routines. Separate the contracts for observations, economic assumptions, results and policy before expanding coverage. [Readiness assessment](HANDOFF.md) lists specific gaps.

## Incremental roadmap interfaces

**M1-01** · `edgar.observations(document, claim=...)` adapts a selected cache document to frozen v1 `observations.Observation` records. Source IDs include mapping, payload and selection. Economic IDs use exact decimal scaling and sorted dimensions. The caller supplies claim scope. Company Facts omits full context and dimensions, retained as unknown. This interface is opt-in and requires no migration.

**M1-02** · `selection.select` filters by period, conservative filing availability, optional observation time or saved fact ID and requested basis before resolving sequences. `edgar.observation_history` checks journal payloads and preserves reversion. Supply complete histories for local reconstruction. Empty payloads have no facts and this adapter cannot reconstruct pre-journal ordering. Existing amendment and conflict safeguards remain in the scanner.

**M1-03** · `claims.reconcile_claim` consumes reviewed consolidated observations through the selector. It checks total and parent equity, preferred, share changes and weighted counts in one USD class. All magnitudes and zeroes need explicit proof. See [methodology](METHODOLOGY.md). Opt-in only, no change to studies.

**M1-04** · `snapshot.snapshot` is an opt-in pure calculation on supplied observations. `Calendar` specifies fiscal windows. The reported view and IDs preserve selected evidence, with an exact common roll and separate quarterly and trailing results. IDs identify selected facts and financial scope, excluding unselected candidates. Freeze `references` to repeat selection on the same inputs. Real scope and comparative consistency still need review.

**M2-01** · `judgments.synthetic` maps a validated single-security v1 ledger. `historical` maps retrospective steps including undo, retaining tax descriptions with already net USD millions. Supply actual shares and a versioned target. `apply` replays a single field in order with one supersession chain per explicit effect ID. Before and after are per share. Links are descriptive. The caller must identify overlapping effects. No inference of a historical recording date or store migration.

**M2-02** · `manifests.inspect_run`, `verify` and `migrate_copy` wrap both stores read-only. See [ADR 003](ADR-003.md) for downgrade, strict replay limits and unprotected legacy labels. No financial output or storage default changed.

**M2-03** · `comparison.assess_date` reconstructs the two-date synthetic case with selected fact IDs and a pinned decision basis. `compare` attributes premium changes in a fixed order and reports isolated effects separately. Stipulated single-class evidence and elapsed time before the first distribution only. No automatic research default.

**M3-01** · `providers.company_facts` wraps prefiltered direct documents. `providers.fixture` maps original dictionaries to `Batch` with indexed extension and unmapped reasons. Both use `selection.select`. Direct documents lack context details filtered upstream. A fixture dimension is preserved and the direct adapter rejects unexpected dimensional input. No inline reader or default change.

**M3-02 initial attempt** · Missing real contexts prevented an eligibility comparison at this checkpoint. The [second attempt](PROVIDER-TRIAL.md) completed the isolated trial. No change to the default provider or financial methods.

**M4-01** · `engines.Forecast` captures annual book and two earnings/payout pairs. `forward`, `inverse` and `policy` separate the scenario grid, solver and classification. `screen` preserves legacy wrappers. Synthetic scan caches the grid by row, rates, shocks and revision. It recomputes threshold and price diagnostics. The historical study cache still keys the full policy. Old cache entries are left intact.

**M4-02** · `cashflow.Operations` is a separate annual unlevered path with explicit taxes and investment. `fcff` discounts cash including its independently derived terminal, while `residual` reuses `accounting.operating_value`. Both return versioned enterprise components. [Exact control](METHODOLOGY.md#independent-control). No production default changes.

**M4-03** · `reconciliation.reconcile` applies the same `CapitalStructure` to two enterprise calculations, reusing `accounting.bridge`. Reports ending and diluted sensitivities, implied terminal return, signed tail effect and unallocated difference. No blended price, instrument-specific dilution or production classification.

**M5-01** · `watchlist.refresh` accepts staged synthetic inputs and a prior content-checked batch. It retains source bindings and independently reuses forward grids, operating comparisons and inverse results. A 365-day example age limit and same-day quote rule apply only to this experiment. All-equity examples assume no competing claims, financing or dilution. The caller retains complete batches. No scheduler or persistent service.

**M5-02** · `valuation compare --offline` reads a synthetic two-date JSON input. `periodic.compare_dates` retains both batches. `periodic.render` verifies the comparison digest and presents stored outputs with incomplete current cases last. HTML and JSON replace separately, so verify the shared ID. Cross-date differences are unallocated. No live feed.

**M6-01** · `afv_stage` runs a single explicitly staged comparison, writing a result and completion marker keyed by ID. [Optional bundle and trial](../examples/serverless/README.md) require parameters and presume one writer. No cloud SDK, schedule or default workspace. [M6-02](PROGRESS.md#m6-02-free-edition-parity) verified identical output from a serverless Free Edition job on the public fixture.

**M7-01** · `demo` uses `importlib.resources` for two exact public CSV paths, with independent explicit overrides. `scan` retains checkout-relative defaults. No private or third-party data is packaged. Packaging changes require a fresh wheel for strict replay.

**M7-02** · [Contributor guide](../CONTRIBUTING.md) and `examples/adapter.py` exercise the fixture reader and selector with an original regional dimension. No new runtime dependency, live service or license change.

**M1-06** · Observation coefficients and absolute raw and scaled decimal exponents are bounded at 256 before formatting. The exact claim and snapshot context reserves 1540 digits for products, alignment and carries and traps inexact arithmetic. Per-share division uses separate 28-digit half-even rounding. No valuation tolerance change.

**M1-07** · `selection.select` computes each observation’s effective date once as the later of provider release and the day after filing and UTC acceptance. It uses that date for both cutoff and priority. The provider date remains intact in provenance. No change for already conservative inputs.

**M2-05** · `comparison.assess_date` accepts only E2 adjustments. Undo must restore the immediately superseded amount. This preserves the original single-channel attribution, while the general synthetic ledger continues to support E1 and E2.

**M3-04** · `filing_pair.read_pair` checks private receipts, accession directories, metadata, schema and linkbase types, then compares signed inline observations with extracted XML. `audit_pair` isolates restatement dimensions and exercises the shared selector. A null claim matches only an explicitly requested null claim. See [pair procedure](PROVIDER-TRIAL.md).

**M3-02** · `examples/edgar_pair.py` runs the optional reader and comparison in separate interpreters. The direct pair supplies context selection and provenance. The trial does not install a provider. See [results](PROVIDER-TRIAL.md).

**M5-04** · `screen.quotes_for` validates canonical dates, provider, currency, basis and close before using the selected quote. Invalid quote values stay out of watchlist reasons. The latest eligible quote must still be unique.

**M5-05** · `watchlist.calculate` validates filing identifiers, finite operating inputs, positive shares and positive opening and closing capital before accepting a source. A rejected candidate with a computable fingerprint retains `rejected_id` and a reason in its own batch. Forecast and quote failures leave accepted bindings intact. Preserve earlier batches separately. Old bindings are never erased automatically, including those created by earlier builds. Rebuild from inputs in a separate history if an earlier build accepted invalid data.

**M8-01** · `python -m valuation.case first` selects one reviewed annual filing from local inputs, calls the existing statement checks and both enterprise methods and freezes the comparison for strict replay. [Boundaries and source assumptions](CASE.md).

**M8-02** · `valuation.case next` consumes a frozen annual ID, a consecutive quarter and a separate quote and decision. `case_change` applies retrospective adjustments and renders the comparison using stored values. Replay requires matching code. [Commands and limits](CASE.md).

**M8-03** · M8 checks positive opening and ending shares and nonnegative gross changes. `WeightedCapitalStructure` compares diluted against basic weighted shares, independently of ending shares. The generic point-in-time bridge still checks diluted against ending. Both averages move in the share step.

**M8-04** · M8 v2 outputs keep the annual lease total and a separately supported allocation. Without a split, `case.assess` withholds a point and `case_change.bridge` compares the two endpoints separately. [Output contract](ADR-005.md).

**M9-01** · `valuation.assessment.evaluate` pins a resolved request, caches the two-method grid, stores private attempts and emits the [versioned display contract](WATCH.md). `valuation show` reads the immutable view by ID.

**M9-02** · `batch.refresh` selects by economic period and effective date, binds accepted evidence, reuses normalized snapshots and advances local pointers for successful forward assessments. `annual_feed` reuses M1 claims and the direct SEC metadata reader. [Feed requirements](WATCH.md#annual-evidence-input).

**M9-03** · The `watch` dispatch in `cli.main` and the default `watch_demo.example` both use `batch.refresh` then `watch_report.publish` for local annual HTML and JSON. `assessment` identifies changes and projects optional signed judgment history. Prior views still read. See [usage and limits](WATCH.md).

**M9-04** · [Benchmark](BENCHMARK.md) used the installed watch command unmodified on two common session dates. SEC index verification alone cannot fill contextual fields or grant price rights.

**M9-05** · [ADR 006](ADR-006.md) and [identity contract](WATCH.md#historical-identity) cover the new claim index and shared pinned continuity check. Legacy records stay in place.

**M9-06** · [Version 2](ADR-006.md#assessment-version-2) records [receipt and change attribution](WATCH.md#receipt-and-change-bridge). Source identity and forecast reuse are separate. The ordered bridge discloses a remainder and a distinct price delta.

**M9-04** · The [repeat run](BENCHMARK.md) used assessment-2. No issuer-specific workarounds or coverage substitutions.

**M7-03** · [Local candidate](RELEASE-CANDIDATE.md) pins version 0.1.1.dev1, the explicit examples namespace and exact wheel contents. The following checklist commit changes only documentation and queue state.

**M9-07** · `cli.watch` rejects unused overrides before refresh. `watch_report` shows priced coverage and the existing permitted recovery text in collapsed rows. [Input troubleshooting](WATCH.md#recover-a-rejected-command) documents how to rerun earlier commands. No new data rules or financial assumptions.

**M9B-01** · `valuation.bundles` collects recent SEC annual packages in a private store with separate retrieval receipts, accession chains and immutable run manifests. [Limits](BENCHMARK.md#m9b-acquisition-and-independent-checks). No live acquisition proof for the panel yet.

**M9B-02** · Optional offline `examples/inline_inventory.py` compares EdgarTools transformations with captured numeric SEC instances. [Scope and exclusions](PROVIDER-TRIAL.md#m9b-numeric-inventory).

**M9B-03** · `valuation.market_observations` imports reviewed SEC closing evidence privately and independently of valuation eligibility. [Boundaries](BENCHMARK.md#independent-close-acquisition). No automatic display authorization or filling of missing dates.

**M9B-05** · `valuation.coverage` compares two pinned local watch outputs with filing and market manifests. Per-stage HTML and JSON preserve missing contexts, observed failures and independent price coverage. [Run and scope](BENCHMARK.md#coverage-by-stage).

**M10-01** · [Audit baseline and common equity definitions](PENMAN-AUDIT.md#common-equity-and-price) separate the equity library from the operating watch. No runtime change.

**M10-02** · [Operating measures](PENMAN-AUDIT.md#operations-and-market-comparison) distinguish financing, investment, terminal economics and the carried common comparison.

**M10-03** · [Review and change measures](PENMAN-AUDIT.md#review-and-changes) describe actual bridge ordering, limits on reuse and absent mark tracking.

**M10-04** · [Findings and verification](PENMAN-AUDIT.md#findings-for-independent-review) apply to 2b7501a. Audit completion is independent of benchmark success.

**M9B-01** · [Bounded capture](BENCHMARK.md#bounded-panel-capture) verified embedded and separate linkbases without runtime changes.

**M9B-02** · [Annual context checks](PROVIDER-TRIAL.md#annual-presentation-checks) verify two annual layouts separately from normalization.

**M9B-07** · Optional [context verification](BENCHMARK.md#verified-inventory-coverage) uses context_evidence.verify and the shared inline_inventory reader. No new mandatory dependencies. No assertion of claim eligibility.

**M9B-08** · [Normalization comparison](BENCHMARK.md#normalization-comparison) scopes optional generic standardization and independent controls. No runtime dependency change.

**M9B-04** · [Annual adapter](BENCHMARK.md#annual-evidence-adapter) · `python -I -m valuation.annual_adapter` verifies individual inventories, records review scope and signed component controls, then stages a private annual feed. `annual_feed.admission` withholds unresolved evidence ahead of the original gates. The CLI displays allowlisted recovery text. No policy changes.

**M9B-09** · [Annual review admission](BENCHMARK.md#reopening-staged-evidence) rechecks security, period, cutoff, split proof and scope digest before relying on staged inputs. Existing views remain readable.

**M9B-10** · [EPS note controls](BENCHMARK.md#basic-earnings-and-ownership) in `annual_notes.py` use verified local XML locators. `Ledger.ownership` separates consolidated, parent and common roles. No change to eligibility.

**M9B-11** · [Private obligation controls](BENCHMARK.md#obligations-and-lease-review) in `annual_checks.py` bind declaration vintages and aggregate payments. Shared `case.py` helpers test conditional settlement and lease endpoints without changing annual admission.

**M9B-04** · [Installed retry](BENCHMARK.md#bounded-retry-after-annual-review) used the 290e8a5 wheel unchanged. Diagnostics preserve original evidence and cannot authorize pricing.

**M9B-12** · [Opt-in earnings research](BENCHMARK.md#conditional-common-earnings) restores pinned roles and inventory from the staged batch. Immutable annual-repeat-1 results require explicit rates.

**M9B-13** · [Reverse earnings](BENCHMARK.md#reverse-earnings-evidence) resolves an optional separate market manifest. Derived measures require both local permissions and a verified claim and session.

**M11-01** · [Read-only mapping comparison](BENCHMARK.md#five-mapping-candidates) confirmed existing selection. Retain current adapters.

**M11-02** · [Impact controls](BENCHMARK.md#output-specific-uncertainty) preserve original precision and exposure groups. No override of missing or contradictory claims.

**M11-03** · [Interim controls](BENCHMARK.md#interim-and-annual-earnings-quality) use edgar trailing and after-tax judgment replay behind valuation.earnings. Preserve annual age and withhold unsupported trailing adjustments.

**M11-04** · [Parent roll](BENCHMARK.md#common-claim-evidence) triangulates components, direct movements and gross shares independently of any ownership allocation.

**M11-06** · [Entry arithmetic](BENCHMARK.md#entry-policy-controls) consumes trusted, validated model outputs. Only refusal is reachable from the installed panel until the common model is available.

**M11-07** · [Operating diagnostics](BENCHMARK.md#operating-review) bind restricted subsets to location dimensions and primary text. Other income and cash conservation controls cannot authorize classification.

**M11-09** · [Rate identity](BENCHMARK.md#rate-identity-and-precision) validates decimal size before exact normalization, preserves all rate keys and isolates report rounding.

**M11-04** · [Common attribution](BENCHMARK.md#source-bound-common-attribution) adds a versioned opt-in claim review separate from parent and economic outcomes. Positive allocation awaits verified instruments.

**M11-03** · [Quarterly roles](BENCHMARK.md#quarterly-common-evidence) use private primary receipts, submission metadata, EdgarTools and original table columns. The signed sensitivity is reversible. Parent balances are separate from ownership.

**M11-04** · [Annual common allocation](BENCHMARK.md#annual-common-allocation) now rechecks the dated instrument and amendment assessment before releasing reported balances. Economic participation remains separate.

**M11-05** · [Dated forecast trial](BENCHMARK.md#dated-forecast-trial) adds optional `--thesis`. `forecast_bridge` binds class, awards, dividend calendar and event scope. `forecast` projects owner earnings, validates against `model.project` and discounts distributions independently. `forecast_report` shares narrative and schedules between CLI and HTML. The reporting anchor never supplies a dated model.

**M11-10** · [Material event validation](BENCHMARK.md#material-event-validation) uses event_evidence.Sources to reconstruct dates and re-read original receipts. Approval, incorporation, limits, exercise and economic effects are separate checks. EventGap reports recovery without disclosing raw evidence.

**M11-05** · [Conditional December pair](BENCHMARK.md#conditional-december-pair) verifies plan, recast, governance and the single offering. `settlement.py` derives tax and replacement inputs. `financing.py` ties the series to proceeds and schedules finite carry. `common_forecast.py` adds fade, earnings bridges, independent distributions and sensitivities.

**M11-06** · [Paired purchase demonstration](BENCHMARK.md#paired-purchase-demonstration) · With an explicit thesis, valuation.earnings resolves permitted closes separately from reverse hurdles after valuation. valuation.entry_report.assess reuses trusted rows for price or policy changes, rebuilds the assessment and removes obsolete disclosures. The full CLI revalidates inputs on replay. valuation.purchase compares the exact limit before formatting. Margin selection is exclusive and optional. Earlier frozen outputs retain their original build.

**M12-01** · [Frozen attribution](METHODOLOGY.md#frozen-common-attribution) · valuation.common_attribution rebuilds reviewed scenarios, then reconciles payments and isolated changes with --attribute. Price differences are rebuilt on authorized comparisons only. Omit the switch to disable.

**M12-02** · [Sensitivity grid](METHODOLOGY.md#competition-and-reinvestment-challenge) · --challenge runs valuation.challenge on unpriced rows after attribution, then checks a bounded persistence fraction separately with permitted closes. No feedback into the original forecast.

**M13-01** · [Field ledger](INPUTS.md) · --measure restages evidence against the development-only manifest and reports use-specific aggregate and detailed results. valuation.field_audit leaves all admission gates intact.

**M13-02** · [Local statements](INPUTS.md#standardized-statement-comparison) · valuation.standardized exports the pinned generic reader output. --statements passes the seal to valuation.statement_comparison through the existing field ledger. All three arms use identical selectors and financial checks.

**M13-03** · [Historical metrics](INPUTS.md#additional-annual-common-presentations) · --portable reads issuer-independent note roles via annual_notes, then common_metrics verifies parent attribution and basic earnings. Legacy control replay is callable separately. Annual metrics confer no new screen eligibility.

**M13-04** · [Panel command](INPUTS.md#measure-the-development-panel) · `valuation/development.py` checks the segregated roster and original bindings, compares verified fields and reports the highest result and next evidence by date. `valuation/earnings.py` distinguishes additional EPS results from historical counts.

**M13-05** · [Frozen rules](BENCHMARK.md#frozen-development-run) · The installed workflow at 88d59d4 remains unchanged. See [one-company onboarding](INPUTS.md#onboard-one-development-company) and [future transfer protocol](ROADMAP-HANDOFF.md#next-unseen-sample-protocol).

**M14-01** · [Blocking inputs](BENCHMARK.md#blocking-inputs) · `--blockers` adds a conditional evidence audit to the development comparison. Source, output, scope and alternative routes stay separate.

**M14-02** · [Normalized command](INPUTS.md#normalized-statements-first) · `valuation.statement_first` uses the existing selector and equations with a targeted parent exception. `annual_adapter.Ledger.attribute_parent` shares the original disjoint equity test. The full comparison stays available.

**M14-03** · [Annual ownership preflight](BENCHMARK.md#annual-anchor-attempts) · `--annual-anchors` adds separate period and availability, signed component, holder distribution and treasury movement diagnostics via `valuation.annual_anchor`. No price input or change to eligibility.

**M14-04** · [Residual growth](METHODOLOGY.md#reverse-residual-growth) · `--residual-growth` computes the finite extension before matching prices. `valuation.residual_growth` solves the separate price question after the existing purchase and permission checks.

**M14-05** · [Original checkpoint verification](BENCHMARK.md#restricted-replay) used the retained installation and segregated development manifests. Only a separate reviewer can close M11-08.

**M15-01** · [Submission windows](BENCHMARK.md#filing-history-recheck) bind rights and intervening events to local sources before approval. Missing coverage suppresses dependent claims. Existing freeze requires its original installation.

**M15-02** · [Annual evidence](BENCHMARK.md#annual-claim-routing) shares the restored ledger with field measurement. Both earnings routes now precede class review. The portable route keeps parent and gross share schedules distinct from rights and future economics.

**M15-03** · [Fiscal studies](BENCHMARK.md#fiscal-research-boundary) use annual flows, separately verified settlement and explicit economic decisions. The calculation is executable. Current evidence does not authorize any annual valuation.

**M15-04** · [Annual provider comparison](INPUTS.md#equivalent-annual-comparison) consumes signed normalized observations after original controls. The optional trace is separate from financial output identities.

**R1-01** · [Single ticker](TICKER.md) uses the annual inventory, affirmative instrument citations and filed equity movements. The separate DuckDB result key preserves earlier methods. No amendment completeness inference.

**R1-02** · [Uncertainty and reuse](TICKER.md#reuse-and-uncertainty) separates supported level, cached forecasts, permission checks and dated comparison. Profile edits bind the exact original, filing and expiry. Provisional schemas fail the entry boundary.

**R1-03** · [Local reports](TICKER.md#read-the-report) render the stored assessment, date bridge, driver stresses and prior differences. Private files are standalone snapshots.

**R2-01** · [Original evidence](TICKER.md#two-original-information-sets) uses as-known filing metadata, exact role and period selection, a current primary tie and a separately replayed legacy control. Older original acceptances unavailable.

**R2-02** · [Business model](TICKER.md#business-experiment-before-price) derives incremental returns from historical margins, capital needs and share settlement. Forecast years fund next sales. Four continuation policies and separate Decimal shareholder cash checks remain provisional.

**R2-03** · The optional `compare_with` map revalidates an earlier date before ordered attribution. Inverse growth replaces only the continuation for the repricing diagnostic. Historical control comparisons remain separate. See [review handoff](ROADMAP-HANDOFF.md#r1-and-r2-review).
