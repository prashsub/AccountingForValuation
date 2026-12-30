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
