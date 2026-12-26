# Ticker intake · local research

The [product charter](../CHARTER.md) defines the coverage denominator and the [support table](SUPPORT.md) defines claim eligibility. Keep the entire working store and provider settings private. Historical receipts and accepted R14 commands remain readable without conversion.

## Dated discovery

`valuation.ticker_discovery.plan` takes a financial archive, a sequence of ticker and ISO date pairs, shared settings and an optional bounded transport. It emits an `intake-1` plan with version `ticker-1`. Each normalized pair has a resumable request under `requests` and the body remains under `plans` by digest. A retry points to its new plan without replacing the earlier body. Inspect the gap and the next step before retrying.

The default route retrieves the [SEC ticker and exchange file](https://www.sec.gov/search-filings/edgar-search-assistance/accessing-edgar-data) once per provider vintage. Discovery uses it only to locate submissions. The symbols in a private list never form part of a URL. Recheck current [source permissions](https://www.sec.gov/about/webmaster-frequently-asked-questions) before acquisition. The user agent is process-only. The existing transport restricts hosts and paths, refuses redirects, journals attempts, waits a second between calls and stops on denial. Use one writer per store and retain its cumulative journal through interruptions.

A retained submissions archive can be searched offline with `lookup` set to `retained-submissions` and its original retrieval vintage. This mode cannot establish completeness beyond the retained candidate set. Previously captured directory vintages can be included via `prior_directories`. A historical alias absent or reused in the current directory requires prior lookup evidence. A reviewed lead in `historical_leads` supplies `issuer`, `aliases`, `since` and `through` only to narrow the search. Overlapping different issuers remain unresolved. Neither a lead nor the current directory proves a historical listing.

For each cutoff the ledger selects accepted eligible filings from a four-calendar-year lookback starting January 1. It checks older submissions pages, accession indexes and primary documents. It uses actual fiscal boundaries, including prior-year interim comparatives, and retains amendments and post-period event review. A later disclosure cannot enter the earlier selection. The original reporting context must tie issuer, symbol, security title and venue together. Unconfirmed or competing claims stay out of valuation. Review amendment and listing changes before relying on the accounts. Foreign and specialist structures can stop earlier than the ordinary-company path.

Run `python -m pytest -q tests/test_ticker_discovery.py tests/test_filing_selection.py tests/test_ledger_intake.py`. Offline archive checks additionally remove and restore original evidence on a copy. Never delete the working request journal to reset a limit.

## Issuer memory

The ledger maintains `issuers/<ten-digit issuer>.json` under the private store. A verified original cover creates an `issuer-1` record even if the security is unsupported, an amendment is unresolved or no financials can be prepared. An unknown alias remains only a request. The profile is never the authority for establishing ownership.

- Each dated case retains the alias, security if confirmed, exact title, venue, cover context and receipt ID, fiscal ends, selected filings and unresolved questions. Cases and review notes are keyed by content. A later date or changed filing adds a case.
- Review notes link the financial ID and mapping versions to reporting periods, presentation, applied and rejected decisions, issues and status. Existing financial snapshots retain the original amounts, scoped adjustments and effects. Keep price observations, access grants and forward assumptions outside this file.
- `decisions` starts empty. Only supported, reviewed, active rules with a matching security and dates may be offered to the existing ledger checks. Evidence, rationale, exclusions, invalidation and rollback instructions are required. Changed sources must pass the applicable evidence checks again. Never infer an adjustment from a blank list.
- The `issuer-history-1` envelope records the current digest and previous versions. Writers lock the individual issuer through the OS, re-read, validate and publish flushed bytes by atomic replacement. A retry leaves an identical version unchanged. The empty lock marker holds no profile data. Do not share active files across machines.
- Work on a copy for migration. After discovery, `issuer_profiles.migrate(root, cik, legacy)` accepts the prior ledger's decisions and classification for that issuer. It preserves evidence identifiers and refuses conflicting decisions, unknown settings and out-of-scope approvals. Archive unrelated legacy settings separately. Keep the original file unchanged. `issuer_profiles.rollback(root, cik, revision)` restores an intact prior version without deleting history. Subsequent discovery still checks the current evidence. Previously exported copies remain subject to their original permissions.

Run `python -m pytest -q tests/test_issuer_profiles.py tests/test_ledger_profiles.py`. The batch audit must find every verified issuer and the exact recorded case. An empty verified population is unmeasured.

## Installed workflow

Install the [local package](../README.md) with the `filings` extra for original documents. Run from a separate private directory. In `private/provider.json` set `store` to a data directory, `rights` to a grant JSON file, `vintage` to the UTC date of the submissions capture and `limit` to the cumulative request ceiling (1 to 250). Use ISO dates. For a live run reserve at least one request for price with `price_reserve` below the limit. Keep a stable vintage for replay. Change it only for an intentional discovery refresh. A new filing uses a new review cutoff.

Use the [grant contract](FINANCIAL-REPLAY.md) for SEC-EDGAR and verify automation rights before supplying `SEC_USER_AGENT` through a private process environment. A ticker and a date are sufficient to initiate a request. The default is offline. `--config` overrides the settings path. Explicit filing acquisition retrieves only the selected source documents. A historical price request is a separate opt-in stage after the estimate exists.

```text
valuation research --ticker SYMBOL --as-of YYYY-MM-DD --acquire-filings
valuation research --ticker SYMBOL --as-of YYYY-MM-DD --offline
valuation research --list queue.txt --as-of YYYY-MM-DD --as-of YYYY-MM-DD --offline
valuation research --ticker SYMBOL --as-of YYYY-MM-DD --acquire-price
```

Replace placeholders with the requested symbol and distinct dates. Use one symbol per line or the existing private batch format. The console returns private JSON. Open the relative `html` file under the store and its companion `review.json`. A successful command can contain unresolved rows. Inspect their issues. The `run` digest addresses a `ticker-review-1` record with plan, profiles, accounts, policy, frozen estimates, quote pointers and report ID. The profile audit counts verified issuers once regardless of dates or classes. Reopen a financial record alone via the [ledger reader](MODULE-RELIABILITY.md#installed-verification).

### Resume a judgment

The console's `profiles` entries give the relative `forms` for each request in input order. Open the relevant local form. Leave `scope` unchanged. The program supplies evidence references. No analyst enters internal keys. Review the original evidence, fill in the applicable fields and set `approved` to true only for a defensible treatment. Repeat the same command offline. A changed scope produces a separate form. No empty form approves a calculation.

1. **Accounts.** The supported treatments are `employee-plan`, `quarter-columns`, `combined-capital` and `retained-income-1`. Confirm the components and every applicable event, reason, exclusions, invalidation and reversal. A signed decision enters the issuer history. The reconciliation must still pass. To withdraw an approved treatment disable its form, restore the earlier profile revision and repeat. A different treatment needs conflict resolution first.
2. **Forecast.** For a reconciled supported claim, review the selected one-year method, continuation, hurdles, replacement, taxes, distribution rights and explicit exclusions. Supply the stated distribution dates and amount if the treasury method requires them. The estimate and method assumptions are stored separately before reading prices. Unsupported methods and missing approvals withhold the estimate.
3. **Price.** The integrated [indicative](ADR-012.md) route requires explicit `tiers-1`, a current session-specific SEC-NSCC-CNS grant and a reviewed archive digest. Confirm CUSIP, identity, split, distribution, session, settlement and fallback evidence, reference links, review vintage, rationale and research purpose. Use `no contrary evidence` only after resolving conflicts. The prior-session check and instrument match still apply. Withdrawn rights remove the comparison on replay. Protect earlier static reports separately. The existing independent export path remains available through the ledger. No price access occurs inside Penman.

The [investment history](INVESTMENT-HISTORY.md) command can link eligible frozen rows. Keep the original configuration, grants, private issuer versions and signed forms with each run. Never place this material in the repository.
