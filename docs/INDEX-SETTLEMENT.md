# Private historical earnings comparisons

Start with a [frozen annual screen](INDEX-SCREEN.md) and the identical Company Facts ZIP. Download both November 2026 files manually from the [SEC](https://www.sec.gov/data-research/sec-markets-data/fails-deliver-data). Keep all inputs, grants and outputs outside version control. The SEC includes securities with outstanding delivery failures and warns that the prior closing price may differ from other sources. Missing dates are common. Never infer returns, zero prices or trading signals from these gaps.

## Prepare and approve

Run from a private folder with the package installed. Replace RUN with the specific annual run directory.

```text
python -m valuation.index_settlement --run RUN --archives cnsfails202611a.zip cnsfails202611b.zip --facts companyfacts.zip --out pending.json
```

Copy pending.json to review.json. Inspect each exact ticker, issuer, security description, share class, clearing identifier and annual accession. Preserve the generated evidence. Set decision to match only for a supported identity, or hold with a short reason. Use block_from with an inclusive ISO effective date for a later event. Leave uncertain cases pending. Record source and event evidence privately. Add these top-level fields to the review.

- origin must be `SEC fails-to-deliver`. Record observed and reviewed instants with UTC offsets, in that order and within the frozen cutoff.
- rights must record an HTTPS terms URL under terms, true for local, derived and reputable, and false for automation. Confirm actual permission separately.

Only after approval, create grant.json with the same origin and rights and a review_sha256 pin. Compute the pin on the canonical JSON using the installed package.

```text
python -c "import json; from valuation.index_sources import encoded; from valuation.index_screen import digest; print(digest(encoded(json.load(open('review.json', encoding='utf8')))))"
python -m valuation.index_settlement --run RUN --archives cnsfails202611a.zip cnsfails202611b.zip --review review.json --grant grant.json --session 2026-11-12 --out settlement
```

Use a dedicated destination. To withdraw, omit --grant and rerun. A changed pin fails, leaving the previous latest pointer intact. A successful run writes a content-addressed directory under runs, then switches latest. Prior outputs remain private historical evidence. Check authorization before using an export.

## Read the results

The importer checks ZIP member, dates, trailer totals, symbol uniqueness and consistent clearing identities. It uses the preceding exchange session, excludes missing and penny entries, and keeps only close dates within the settlement month. It requires a positive annual basic EPS screen filed before that session. It compares later reported share observations available by session against annual closing shares or, if absent, annual basic weighted shares. Missing evidence or a change of 25% or more in either direction withholds the result. This test cannot clear all corporate actions. See [limitations](ADR-017.md).

- comparisons.csv covers every listing on the chosen day. Blank values come with a hold reason. File and line identify the source record.
- shortlist.csv ranks only that day's comparisons by ascending signed fraction at 10%, with alphabetical ties. Flat equals reported annual basic EPS divided by the hurdle rate. Premium equals close minus flat in USD per share. Fraction equals premium divided by close. A negative value means the close was below the flat earnings benchmark. The 8% and 12% columns show sensitivity.
- history.csv contains accepted observations by date. coverage.json separates distinct issuers in the whole window from each session. manifest.json pins inputs and permissions. No rank combines different dates.

## November 2026 workstation run

The December 27 roster contained 503 listings for 500 companies. This retrospective exercise used the December 30 [annual run](INDEX-SCREEN.md#december-30-2026-workstation-run). It cannot reconstruct membership or all information known on the price date. Both SEC files passed row and share totals for 112,832 records. Of 503 listings, 501 had stable exact-symbol identities somewhere in the archives. No class suffixes were guessed.

November 12 was selected for breadth before ranking on price. The November 13 settlement file supplied the previous close. Five spot checks against separate SEC pricing supplements agreed to the cent. The controls do not establish a second source for all securities.

| November 12 selection | Distinct companies |
|---|---:|
| Frozen roster | 500 |
| Positive annual earnings screens | 348 |
| Filing available before the session | 324 |
| With a matching close | 317 |
| Held for share evidence | 8 |
| Held for spin-offs | 4 |
| Held for uncertain identity | 3 |
| Held for a superseded annual filing | 1 |
| Eligible indicative comparisons | 301 |
| Of those, also in the annual common-book subset | 99 |

The trial found one annual record over 400 days old on the price date. A [newer annual report](https://www.sec.gov/Archives/edgar/data/21076/000002107626000034/0000021076-26-000034-index.htm) had been filed. The private review now explicitly excludes that case. The frozen inputs and existing annual results remain unchanged. This was a manual exception. An export cannot establish completeness of the filing history.

Across 18 observed November sessions, 312 companies supplied 2,617 eligible issuer-date pairs. Counts varied from 77 to 301 per day. No other date reached 300. The single-day shortlist covers 60.2% of the roster. Among the 199 companies withheld, the largest categories were specialists (104), annual filings unavailable before the session (24) and nonpositive EPS (23). The separate December sample of ten reviewed comparisons and two growth results is unchanged. Do not add the two samples together.
