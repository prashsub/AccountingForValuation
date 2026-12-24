# Annual watchlist · local research

## Assessment contract

[ADR 004](ADR-004.md) describes the boundary. The Python entry point accepts an already resolved, reviewed annual snapshot. See [the contract fixture](../tests/test_assessment.py) for a complete example. This is an opt-in experiment. Existing case, scan and replay readers remain separate.

```python
from valuation import assessment
view = assessment.evaluate(request, directory)
pinned = assessment.read(directory, view["id"])
assert pinned == assessment.decode(assessment.encode(view))
html = assessment.render(pinned)
```

Use `valuation show ID --out DIRECTORY` for the same JSON. Keep the directory private. Local access relies on filesystem permissions. An identifier carries no authority. There is no server, user management or external delivery.

- `Request` pins symbol, issuer, common claim, public cutoff in New York, filing reference, snapshot and judgments, forecast terms, method and policy versions and optional raw USD quote. The engine expects USD millions and shares in millions. The closing denominator sets the per-share comparison. Weighted averages supply the EPS sensitivity. Policy `annual-flat-1` carries the two-year zero-growth operating experiment from [M8](CASE.md) to the cutoff and stresses the central rate by two points either way. The implied amount is constant annual after-tax operating income conditional on the rate and cash bridge.
- `assessment-2` carries unrounded decimal strings from the engine, explicit units, ISO dates and an end-of-day timestamp. Missing values are null. Read applicability, stable reason and recovery text before comparing observations. A valid forward result can lack a price. Only an eligible raw close on the requested session can drive a premium or an inverse result.
- Keep original observations, private notes and provider identifiers outside the display schema. Non-synthetic requests require explicit permission for estimates and separately for price-derived fields. Lack of permission withholds those results. Local permission to view a quote does not imply redistribution rights. Never publish private outputs. Unknown schemas and modified records fail closed.
- The request, forward calculation, attempt and display have separate identifiers. The forward key excludes price. Attempt timestamps and diagnostics live separately. Reopening a view reads its pinned bytes without rerunning today's engine. Treat this as a single-writer store. Preserve the directory with its matching code. Test changes in a separate directory and revert by reopening the original with the original wheel. No migration of earlier stores is required.

## Annual evidence input

Use one private input directory for the whole batch. The calculation path is `batch.refresh(tickers, cutoff, feed, root)`. `batch.read_feed` accepts a common provider export called `feed.json` and optional `quotes.csv`. For an executable example of the export shape run `python -c "from valuation.watch_demo import panel; import json; print(json.dumps(panel(['ORCH']), indent=2))"`. This creates original synthetic facts. No issuer-specific templates, forecasts or per-company mappings are needed. A provider must supply complete source observations for a valuation.

- The `annual-feed-1` object includes `synthetic`, `filings`, optional `decisions` and either `quotes` or the separate CSV. Non-synthetic exports require explicit `metrics_allowed` and `price_allowed` booleans for local display. A single record has symbol, issuer, claim, business kind, accession, form, start, end, filed date, accepted and observed timestamps with offsets. Use ISO dates. Optional `valid_from` and `valid_until` bound the symbol assignment. `available` can impose a later embargo. Select the latest annual period, then latest eligible public day including amendments. Ties with conflicting evidence require review. Use a new accession for changed filing facts. Retain original source files and receipt records.
- Each fact has taxonomy, tag, value, decimal scale exponent, unit, context ID, dimensions, scope, end and nullable start. Only consolidated undimensioned observations with verified units qualify. Preserve raw facts in the private audit. The mapping in `annual_feed.MAP` uses standard US GAAP tags and the provider can also supply canonical field names tied to source contexts as in the fixture. Do not invent absent transactions. An empty dimensions object means the reader verified no dimensions. Use a nonempty `inapplicable` list to withhold rather than convert nonapplicable fields to zeros.
- A second adapter reads paired `*-submissions.json` and `*-facts.json` SEC exports using the same prefix per source. It indexes annual filing vintages and records the later local file modification time as a receipt proxy. It cannot verify the original receipt time, dimensions or single claim. Treat these as triage inputs. A fully contextual source export is required for valuation.
- Quote columns are `security,issuer,claim,date,close,currency,basis,provider,observed`. Require one positive raw USD session close on the cutoff for the selected issuer and claim. A missing quote can still permit a forward value. The experimental calendar covers 2025–27 only.
- Annual windows may be 364, 365, 366 or 371 days. The previous day's closing book and shares supply opening amounts. Check the single common claim, split ratio, gross issuance and repurchases, weighted counts, tax-to-net, OCI, direct movements and ordinary dividends. Require explicit zero for outstanding dividend obligations in this annual path. The separate M8 experiment supports a documented special settlement. Require separate support for lease costs within and outside operating profit if the total is nonzero. Conflicts and unknown splits withhold a watchlist value. M8 remains the sensitivity tool.
- Operating assets exclude cash and short investments. Operating liabilities exclude current and noncurrent long-term debt. Other claims or unresolved financing require review. The zero-net-investment scenario repeats operating profit after lease allocation. Forecast tax of 25% is separate from the reported income tax tie-out. The opt-in central rate is 10%, with 8% and 12% stress cases. No new production defaults. Annual results older than 364 days from period end are stale.
- Optional signed pretax changes in USD millions use a separate `decisions` history. Pin issuer, accession, target digest of the canonical filing, id, sequence, effective and recorded dates, supersedes, rationale and evidence. Reverse a decision with the opposite amount and the previous ID. See `test_decision_undo_and_later_input`. Never encode routing rules in a decision. Flag every affected result as assisted.
- Only successful forward assessments advance a latest pointer. Selection runs every time. Snapshot normalization is keyed by the canonical filing and code. A quote-only change reruns the comparison, a filing change recomputes the forecast, and an identical refresh returns the saved ID. Keep a separate history for each dataset. The tests rename issuers, reverse input order and introduce an unseen identifier without changing the application rules.

## Run, inspect and retry

With the installed environment active, run `valuation demo` from a writable directory. Open `private/demo/annual.html`. The six invented issuers exercise an amendment, a close move, a missing close, an unresolved claim, a failed refresh and stale evidence. The original equity demo remains in `watchlist.html`. Custom overrides target that earlier demo.

```powershell
valuation watch --tickers MSFT,TXN --as-of 2026-07-30 --inputs PATH --out private/watch
valuation show ID --out private/watch
```

Replace PATH with the staged directory and ID with the assessment identifier under Evidence and replay. Alternatively replace `--tickers MSFT,TXN` with `--watchlist names.csv` using one column headed `ticker`. Use one issuer per line, without duplicates. Check the printed counts and recovery messages. Open the printed HTML file locally. `annual.json` contains the matching views, comparison bases and stages. Both overview files are replaced on refresh. Preserve the directory to replay by ID. Correct missing evidence or restore the provider, then rerun the same command. A failed attempt retains the last successful value and date where available.

The heading counts priced comparisons across the full watchlist. Filtering changes the number shown. Each unavailable comparison shows the next step directly in its summary. Open the row for the reason code and any previous successful result. Filter by status, sort by ticker or status and open a row with Enter. Priced means both a valid estimate and an eligible close. Forward lacks a usable comparison. Withheld and failed rows have no estimate. A dash is unknown. Premium is the raw close less central value. The change column compares the last successful assessment, which can include a same-filing refresh. The overview names the first change in bridge order. Expand for the individual effects and separate close movement. Check the input table and price move separately. Ordered judgment entries show dates, supersession and signed effects only. Earlier views without this optional list remain readable.

Browser scope covers local Chrome with scripts enabled and a simulated mobile viewport. Without scripting all records and native disclosure controls remain available. Sorting and filtering require JavaScript. Physical devices, screen readers and other browser engines remain unverified.

### Recover a rejected command

If `watch` exits with code 2, check the message before opening an existing report. It may belong to an earlier run. On older builds including f0d2fc6, a successful exit could silently ignore options belonging to other commands. If you used those options, rerun in a separate output directory and verify the price, judgment list and policy.

| Input | How to supply it to `watch` |
|---|---|
| Symbols | Use `--tickers ORCH,EAST` or `--watchlist names.csv`. Remove duplicate symbols even if capitalization differs. |
| Date | Use `--as-of YYYY-MM-DD` with a valid date. A priced comparison needs a permitted close for that session. |
| Prices | Put annual-format `quotes.csv` in the input directory or use the `quotes` array in `feed.json`. Choose one. The separate `--prices` option is rejected. |
| Judgments | Use the reviewed `decisions` array in `feed.json`. The `--decisions` file belongs to the separate scan workflow. |
| Model | The watchlist uses `annual-flat-1`. It rejects `--config`. |
| Results | Use a writable directory for `--out`. Keep earlier stores intact if a read or validation fails. |

## Historical identity

Both batch and direct calls validate the prior request in `assessment.continuity`. Matching ticker text alone is insufficient. Require the same issuer, common claim, share basis, optional stable security identifier, synthetic flag and both display permissions. Time cannot run backward. Provide the same `share_basis` on the filing and quote (default `raw`). A newly reported split across periods or differing split ratios within a period interrupt comparison. There is no automatic rebasing. Supply stable basis identifiers for nonconsecutive or otherwise rebased evidence.

Bound ticker assignments with inclusive ISO `valid_from` and `valid_until` dates. Use a verified `security_id` on each filing if the same security changes ticker between filings. A rename of the same filing also qualifies when the accession and canonical evidence match. Symbol, assignment dates and receipt are outside the evidence fingerprint. Contradictory facts under the same accession remain conflicts. Ambiguous assignments withhold. Without continuity the batch starts a standalone view. Direct callers must omit an invalid prior ID to evaluate independently.

On a copy, old views remain readable by ID. The issuer-based index starts empty and leaves the earlier ticker pointers in place. The first new successful run seeds it. Legacy accession bindings must match the original shape, including the old symbol. Rebuild from verified source in a separate directory for a legacy rename. Keep the original directory and wheel for rollback. See [ADR 006](ADR-006.md).

## Receipt and change bridge

The default is retrospective public eligibility. Set `known_at` in the feed to an ISO timestamp with an offset to additionally limit local filing and quote receipts. Its separate comparison history prevents leakage from a less restricted run. In both modes preserve acceptance, filing, recording and effective dates. Store a new receipt in private `sources` under the full canonical digest. With multiple equivalent receipts the latest permitted one wins. A different fact for the same accession remains a conflict. A signed adjustment can follow an unchanged filing when the original reviewed target is present, verified and within the knowledge limit. An unavailable or changed target requires review.

A receipt-only refresh validates the new source, preserves the former request, and can reuse the forward calculation. Reopening an earlier ID never substitutes newer inputs. A quote change alone leaves the forward value fixed. The annual `assessment-2` payload adds `attribution`. It lists all changed categories. Technical metadata covers a code revision, a new receipt or a relabeling. A price move plus a new receipt still leads with the price move.

The change bridge holds the current model fixed. Start with the earlier inputs, replace reported inputs, then adjustment, tax and required return, then elapsed days. At each step recompute the carried flat perpetuity less net debt per ending share. The difference from the preceding step belongs to that category, including interactions with earlier changes. A changed filing or judgment can have zero economic effect. Full change less these signed effects is the explicit remainder, which may include model changes and numerical rounding. A changed quote is separate and never enters forward value. Unavailable comparisons stay null. This order explains the model difference, without implying causation.
