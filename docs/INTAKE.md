# Ticker intake · local research

The [product charter](../CHARTER.md) defines the coverage denominator and the [support table](SUPPORT.md) defines claim eligibility. Keep the entire working store and provider settings private. Historical receipts and accepted R14 commands remain readable without conversion.

## Dated discovery

`valuation.ticker_discovery.plan` takes a financial archive, a sequence of ticker and ISO date pairs, shared settings and an optional bounded transport. It emits an `intake-1` plan with version `ticker-1`. Each normalized pair has a resumable request under `requests` and the body remains under `plans` by digest. A retry points to its new plan without replacing the earlier body. Inspect the gap and the next step before retrying.

The default route retrieves the [SEC ticker and exchange file](https://www.sec.gov/search-filings/edgar-search-assistance/accessing-edgar-data) once per provider vintage. Discovery uses it only to locate submissions. The symbols in a private list never form part of a URL. Recheck current [source permissions](https://www.sec.gov/about/webmaster-frequently-asked-questions) before acquisition. The user agent is process-only. The existing transport restricts hosts and paths, refuses redirects, journals attempts, waits a second between calls and stops on denial. Use one writer per store and retain its cumulative journal through interruptions.

A retained submissions archive can be searched offline with `lookup` set to `retained-submissions` and its original retrieval vintage. This mode cannot establish completeness beyond the retained candidate set. Previously captured directory vintages can be included via `prior_directories`. A historical alias absent or reused in the current directory requires prior lookup evidence. A reviewed lead in `historical_leads` supplies `issuer`, `aliases`, `since` and `through` only to narrow the search. Overlapping different issuers remain unresolved. Neither a lead nor the current directory proves a historical listing.

For each cutoff the ledger selects accepted eligible filings from a four-calendar-year lookback starting January 1. It checks older submissions pages, accession indexes and primary documents. It uses actual fiscal boundaries, including prior-year interim comparatives, and retains amendments and post-period event review. A later disclosure cannot enter the earlier selection. The original reporting context must tie issuer, symbol, security title and venue together. Unconfirmed or competing claims stay out of valuation. Review amendment and listing changes before relying on the accounts. Foreign and specialist structures can stop earlier than the ordinary-company path.

Run `python -m pytest -q tests/test_ticker_discovery.py tests/test_filing_selection.py tests/test_ledger_intake.py`. Offline archive checks additionally remove and restore original evidence on a copy. Never delete the working request journal to reset a limit.
