# Unified Penman Investment Assessment

[Charter](../CHARTER.md) · [Decision](ADR-026.md) · [Dated statements](INDEX-REFRESH.md) · [Method and limits](INDEX-IMPLIED.md)

Open `assessments.csv` and filter on the issuer or listing. Each CIK occurs once. The listings column preserves the other indexed symbols. Start with the 10% case, then check 8% and 12%. All rates and fractions in data files are decimals. Money is USD and price comparisons are per share. This is an indicative historical screen, with no buy or sell signal.

## Read an assessment

| Question | Fields and interpretation |
|---|---|
| What did the company report? | Read annual dates, accession, net income, parent equity and basic EPS. Use `financials.csv` for earlier years and `evidence.json` for original tags, units, conflicting observations and flags. A fiscal record can be partial. |
| What did the business earn on equity? | Return on opening parent equity uses reported net income divided by positive prior parent equity for contiguous periods. It describes the parent and can differ from a common-share return. No prior year means no ratio. |
| Which earnings are we using? | Compare `reported_basic_eps`, `standalone_eps` and `assessment_eps`. Inspect `basis`, the associated fiscal and interim accessions, share date, method and source references. `normalized_eps` is populated only for the separate five-year median proxy. It includes losses and is not an independently adjusted measure of recurring earnings. Empty means no approved normalization. |
| What do these earnings support? | `capitalization_10` repeats the selected annual earnings per unit at 10%. `anchor_10` requires a common book proxy and a residual calculation. The `standalone_` columns preserve the original pre-price calculation. Inspect `reconciliation` and `standalone_limit` before comparing results. |
| How much of price is unexplained by flat earnings? | `premium_10` is the indicative price minus capitalization. `premium_fraction_10` divides it by price. A negative sign means a discount. The difference can reflect risk and measurement error as well as growth. Unlinked closes have no premium. |
| What growth would reproduce that price? | `growth_10` is implied perpetual growth in residual earnings. `low_10` and `high_10` are stress limits. Negative residual earnings can mean an expanding deficit. Read the hold at each rate separately. |
| What changed? | `refresh_status` describes the current annual and quarterly periods. Optional `refresh.csv` compares a separate later statement snapshot. It identifies work to revisit. Sustainability and attribution between two valuations remain unmeasured. |

The price-independent annual screen uses reported basic EPS and the original book policy. For matched rows the selected comparison may use supplemental common evidence, a different fiscal filing, a trailing period, a conversion, a cover-share proxy or a historical median. Its basis was reviewed for the historical experiment. Do not infer that all selected cases were constructed without knowledge of price. Preserve negative results and the original comparison when assessing selection bias.

At required return r, earnings per unit E and common book B, the flat capitalization is E / r. Residual earnings equal E − rB. The level residual anchor B + (E − rB) / r must agree with capitalization. A point g must reproduce the price within one cent under B + (E − rB) / (r − g). A book ceiling supports a conditional interval only when the prior solver allows it. Never substitute the ceiling for common book. A known E can still support capitalization and a compatible price gap.

## November 12, 2026 assessment

The cohort is the December 27 roster, 503 listings and 500 distinct issuers. It does not establish membership on the earlier session. All statement selections require filings strictly before November 12. The SEC settlement observations are historical indications. Keep the separate reviewed price sample and the charter's assisted acceptance gates intact.

| 10% category | Issuers | What is available |
|---|---:|---|
| A | 301 | Point estimates, including 13 separately labeled median sensitivities |
| B | 39 | Conditional growth intervals only |
| C | 95 | Earnings benchmarks, including 52 with supported price gaps despite a withheld inverse |
| D | 35 | Financial diagnostics without a supported benchmark |
| E | 30 | 27 paused REITs and three insufficient annual records |

Of 419 dated closes, 392 had compatible comparison inputs. The 52 additional price gaps include 41 book proxies and 11 ceilings. The remaining 27 quotes are unlinked. Across all issuers there are 435 earnings benchmarks. Of these, 346 have a book proxy and a residual anchor, including four standalone book cases without a matched market claim. These mixed historical results do not replace the standalone baseline.

| Measurement | Before November 12 | Before December 30 |
|---|---:|---:|
| Usable five-year financial histories | 347 | 349 |
| Standalone earnings capitalizations | 346 | 348 |
| Standalone book anchors | 116 | 117 |

November has 2,438 fiscal records and 387 latest returns on opening parent equity. Of the 301 growth points, 228 also have the five-year history at that cutoff. A cross-check against the later December histories would give 230 and would introduce hindsight. There are 256 companies with points at every hurdle. Of these, 199 have the dated history and 193 also avoid the median proxy. At 8% the screen retains 316 points and 44 intervals. At 12% it retains 258 points and 27 intervals. The earlier 10% figures excluding the median cases remain 288 points and 39 intervals. No growth result was gained or lost through consolidation.

The 66 companies with new periods at the December cut include 46 previous points, two ranges and 18 holds. The two additional aging flags do not indicate new financial statements. No later price session is inferred.

## Local replay

Start from a verified [annual run](INDEX-SCREEN.md) and [statement snapshot](INDEX-REFRESH.md#refresh-procedure) on the same facts ZIP. Supply actual content-addressed run directories. Use a dedicated private output directory outside the input trees. First run the standalone version with no price files.

```text
python -m valuation.index_assessment --run ANNUAL_RUN --facts FACTS_ZIP --snapshot SESSION_SNAPSHOT --out PRIVATE_OUTPUT
```

For a permitted comparison add `--packet PRIVATE_INPUTS.json`. For a later statement ledger add `--later LATER_SNAPSHOT` independently. The packet is a local JSON object, never a credential or grant by itself. Use the following keys.

- `expected` is the run ID of the authorized [historical comparison](INDEX-REFRESH.md#optional-historical-comparison). `archives` is an array of settlement ZIP paths.
- Supply paths to the existing private JSON files keyed by `review`, `grant`, `consent`, `approval`, `sector-review`, `sector-grant`, `claims-review`, `claims-grant`, `eps-review`, `eps-grant`, `events-review`, `events-grant`, `expansion-review`, `expansion-grant`, `history-review` and `history-grant`. Relative paths resolve from the packet directory. Preserve source restrictions and revalidate all permissions for each new review.

The reader replays the chain in a temporary directory and verifies its run ID. A missing permission input yields standalone results. Mismatched pinned evidence stops the run. Previous files remain private and are not erased by withdrawal. Check the printed run ID and scope before using any earlier output. No scheduled acquisition or network access is required.

Read `latest` under the output root, then open `runs/ID`. `manifest.json` binds the cohort, inputs, statement dates, benchmark digest and historical run. `coverage.json` counts supported answers. `standalone.json` preserves pre-price results by listing. `comparison.json` retains a limited set of dated inputs for quoted rows only. `original_hold` in the combined file is the pinned historical 10% hold. Earlier pre-sensitivity refusals remain in `original_hold_10` in the pinned historical issuer report. Keep retrospective notes and later accessions there. Repeating the same inputs must reproduce the same files and ID. If an immutable file is damaged, retain it for diagnosis and run into a fresh directory.
