# Local decision review

The optional review path adds an append-only record of synthetic common-share judgments to the existing annual model. All commands below run offline with an installed wheel in PowerShell. Start in the repository root with the installed environment active. Choose a new output directory per independent ledger. Run one writer at a time.

```powershell
$cli = (Get-Command valuation.exe).Source
$out = "private/review session"
$common = @("scan","--offline","--watchlist","examples/review.csv","--out",$out)
& $cli @common --decisions examples/initial.json
& $cli @common --decisions examples/initial.json --prices examples/moved.csv
& $cli @common --decisions examples/exclude.json --prices examples/moved.csv
$run = (Get-Content -Raw "$out/assessments/latest").Trim()
& $cli @common --decisions examples/reverse.json
& $cli replay $run --out $out
& $cli @common --decisions examples/initial.json --as-of 2025-12-31
```

## Behavioral contract

1. Frozen reported common equity of 100, annual earnings 15 and 16, and payouts 5 and 6 imply closing books 110 and 120. At 10% both residuals equal 5. The flat reference is 150. Expiry discards all residuals after year two. No growth rate can be solved for expiry.
2. Move raw USD price from 125 to 155. The forecast stays fixed and price less reference moves from −25 to +5. Apply D1 to remove a 2 after-tax gain from year two while holding payout fixed. The reference becomes 145/1.1 and premium becomes 155 − 145/1.1. D2 explicitly supersedes D1. Return price to 125 to recover the initial economics and input ID. All observations retain distinct histories.
3. Require version 1, a complete ordered decisions array, unique IDs, common claim, identified source, dated evidence, author role, e1 or e2, signed after-tax USD/share amount, before, after, rationale and supersedes. The examples give the exact field names. Each subsequent file includes every prior record unchanged. One active value per security and field. Unknown units, unsupported claims, overlapping entries, future dates and broken chains stop the run. A new source with decisions tied to an old version needs a new review directory and newly reviewed ledger.
4. Require explicit zero evidence at the anchor for the synthetic other-claim field. Prior-year zero, missing data and nonzero unresolved claims withhold inference. Ending shares and diluted weighted shares have different roles. Require a raw session close and eligible operating business. A sector change or unavailable inference cannot justify a dollar attribution.
5. Read review.html and review.json for changes since the prior assessment and since the original reported scenario. Apply price, year-one earnings and year-two earnings in that order. JSON includes reverse order, standalone effects, combined interaction already included in the ordered effects, display rounding and residual. A simultaneous source, cutoff or policy change outside this controlled comparison stays unallocated.
6. The SHA-256 run ID covers captured file text, hashes and local read times, policy, prior ID, assumptions, quote basis, version, method and results. Source capture time records local reading only. The input ID tracks the effective scenario. Keep the whole assessments directory private and backed up. The stored replay verifies the selected snapshot and its immediate predecessor, checks code and package, recalculates from stored text and writes stored-ID reports. Missing or mismatched snapshots fail. An as-of scan uses supplied files, validates eligibility at that date and writes historical reports without moving latest. Hashes detect drift and do not authenticate an author.

## Source identity and older ledgers

Every ordinary ledger retains all previous source bindings by security, claim and source ID, including issuers removed from the watchlist. Economic changes under the same identity are rejected before publication. Give a revised row a new source ID. If prior decisions still reference its previous version, begin a new output directory and review those decisions again. Never rewrite the old records. Existing decisions can remain dormant when an issuer is absent. New entries require a present source.

Equivalent decimal spellings and reordered columns or rows do not invalidate the binding. The original file bytes still contribute to run identity. Prices belong in the separate CSV. An unrelated issuer can be added, withdrawn or revised under its own new source ID. Extra watchlist columns are included in the evidence fingerprint.

For read-only access to a schema-compatible older result use `valuation.review.read_snapshot(Path("private/reviewed/assessments"), run_id)` with a full ID and `pathlib.Path`. This verifies stored data and returns the original manifest and rows. Strict CLI replay and extending the chain require the matching code and package. No automatic migration is performed. See [ADR 001](ADR-001.md).

## Historical studies

From a separate working directory containing the original private research inputs, supply a fresh output directory and the absolute restored source path in $src. The package CLI must be on PATH. The independent audit requires Python assertions enabled and the two dated 10% cases plus the excluded bank in the existing order.

```powershell
valuation refresh --offline --config private/research.toml --out "private/study review"
python -I -B "$src/tools/audit_history.py" "private/study review"
python -I -B "$src/tools/check_research.py"
valuation refresh --offline --config private/research.toml --out "private/study review" --as-of 2026-10-07
```

Review watchlist.html, watchlist.json and watchlist-diff.json. An as-of refresh writes replay files and tests filing availability. Historical refresh keeps the existing run history in its own DuckDB file. Keep the inputs, matching wheel, database and first export together for reproduction. The synthetic replay command uses a different store.

The study starts at reported trailing common earnings. Each signed choice affects both forecast years and the retained-equity path. Each undo has a distinct ID and points to the corresponding judgment. These are retrospective alternatives. No issuer fact or management disclosure is edited. Reversals leave the normalized case selected. The fixed anchor includes normalized stub earnings and eligible dividend rights. A flat two-year value cancels opening book, while expiry and growth depend on that estimate. No new special dividends or direct equity changes are forecast.

For matched historical runs, compare quote first, then reported EPS, adjustment EPS and payout at the old hurdle. Apply policy last including interactions. A changed accession flags source evidence. Changes in earnings per share may combine income and shares. A movement in assumptions cannot by itself establish a filing as the cause. Review thresholds change with the entire grid and cushion. Neither the grid nor the separate finite fade covers all possible futures.

## Rollback and limits

Omit --decisions for the ordinary scan or use valuation demo. For an exact rollback use the earlier wheel and a disposable copy of the earlier database. Never point an experimental writer at the only copy of prior history. Keep separate output directories for each code version. No provider, credentials, external automation, licensing change or optional adapter is required. Rights review remains open.
