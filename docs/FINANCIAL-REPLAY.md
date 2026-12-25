# R11 · Ticker to reusable financials

## What the baseline actually saves

The comparison starts at the R10D installation with the R11 planning changes. The private freeze pins the two dates, symbol spellings, eligible evidence, selection rule and prior outputs before implementation. It covers different fiscal calendars, allocations, a prior single-source comparison, and an incomplete operating case. Keep regulated, holding and foreign program questions on the R10 evidence list. A filing URL, public balance equality or dated identity alone earns no original-document credit.

| Path | Work performed and durable boundary |
|---|---|
| Ticker | `local_list.entries/resolve` checks the listing window and class. `local_study.study` joins intake, catalog metadata and screening observations separately. Only a compatible issuer profile reaches `rolling.refresh_session`. |
| Dated batch | `research_watch.evaluate` calls `watch_snapshot.snapshot` before `transfer.price`. `watch_snapshot.dependencies` reopens referenced files and inventories even on a hit. The key covers the entire package revision and the bound profile. A page-only code edit therefore changes the baseline key. |
| Supported case | `bundles` stores original bytes and receipts. `inline_inventory` and the quarterly reader retain contexts. `transfer_annual.build` reads the normalized ledger and publishes knowledge. `refresh_facts.recover` bridges comparable periods. The treasury treatment estimates earnings before the snapshots pointer is published. The snapshot already contains a forecast. A compatible price adds market requirements later. |
| Partial case | A dated claim with only catalog leads reaches the missing-profile exit of `local_study.assess`. The dashboard retains the accession timeline, unconfirmed clocks and next evidence. No parser, economic engine or price lookup is credited for skipped work. |
| Other routes | `transfer.forward` also dispatches to `weekly.build` and `earnings_power.build`. The older study and watch routes perform overlapping filing selection, book and period checks. `history.revision` hashes all Python modules. `history.connect` stores separate historical results in DuckDB. Neither that result cache nor a report is an independent set of financials. |
| Presentation | `local_page.render` embeds the canonical report. `refresh_watch.commit` publishes versioned runs, pages and the current pointer. A dashboard refresh can reuse a priced study's underlying price-free calculation but cannot substitute for an independent financial reader. |

Keep those readers for comparison. Add opt-in content-addressed records between original receipt, context, selection, reconciled financials and explicit forecast. Invalidate from the earliest affected stage and recheck rights even on a hit. Keep package revision for audit separately from the stage inputs.

## Measurement

`stage_counts.count` rejects missing stage states and repeated security dates. Its denominator includes all attempts. Each stage counts automatic and assisted successes separately from partial, withheld, failed, skipped and unattempted work. A verified filing and an issuer-wide aggregate are different observations. Identified issuers and distinct claims use different keys. The private audit records per-run file access, returned snapshot IDs, elapsed time and cache hits. Manual setup time before measurement remains unknown. Report changes against the same frozen inputs before crediting new evidence.

## Private contract and rollback

`valuation.financial_store.Archive` adds a separate, opt-in single-writer directory. The old inventory and assessment readers remain available without migration. Use a new directory for incompatible schemas. Current grants are supplied separately. Only the original provider boundary writes source receipts. Receipts bind an HTTPS locator, identity and role, availability day, observed instant, content hash, optional prior version and permission snapshot. Raw bytes and canonical JSON use separate hash namespaces. A new capture may supersede an earlier receipt. It does not overwrite its bytes. Keep the previous ID for rollback where rights still permit it.

`scope` binds a reviewed alias interval to issuer, venue, instrument, class, listing revision and cutoff. The financial record envelope is `financial-1`. Each step owns its version, explicit inputs and parameters. A cache entry ties those to an immutable record ID. Derived records retain distinct upstream IDs. Original ordinal, issuer, filing, expanded concept, full context, period, unit, scale, sign and original precision survive in `fact`. Raw observations stay separate from decisions and standardized facts. Several reported contexts may support one measure. One fact can inform different measures without implying that they can be summed.

The independent read walks all upstream receipts and checks current permissions, version, date and hashes. A missing grant, silent change or future input stops reuse. Private storage is trusted, with digest checks for corruption. The application does not grant rights or enforce deletion outside the store. Keep denied data inaccessible and comply with source retention obligations. The optional directory is reversible by selecting earlier IDs and readers on permitted copies. Gaps retain a stage, reason, scope, supporting references and a correction. A missing original and an inaccessible original have different remedies.

## Explicit filing intake

Run `python -I -m valuation.ledger_cli intake --offline --config settings.json --store trial` from a private folder using the installed package. A missing original remains a gap. To retrieve authorized missing files only, replace `--offline` with `--acquire` after reviewing [SEC access](https://www.sec.gov/search-filings/edgar-search-assistance/accessing-edgar-data), rights and the request manifest. No default command contacts a provider. Declare the real SEC contact in the acquisition process only. Each direct request exposes its requested SEC document or issuer to the SEC. Never upload the local list, reports or settings.

- The settings file names a `tickers` text file, reviewed `listings` from the [local study](LOCAL-LIST.md), ordered `dates`, earliest filing day `since`, dated metadata capture `vintage`, `limit` and `rights` file. Use a new vintage for new submissions information. A vintage identifies a captured catalog. Eligibility still depends on the individual filing and UTC acceptance clocks.
- The rights map requires an `SEC-EDGAR` entry with `terms`, `local`, `derived` and `automation`. Grants must be based on actual rights. Removing a grant prevents serving its sources. Keep original files, manifests and outputs private.
- Start with an empty `requests` object to inventory eligible filings. Each approved issuer key maps to decision dates with explicit `accessions` lists. Optional `exhibits` maps accessions to exact indexed filenames. `components` requests the indexed schema and XBRL members. `facts` separately requests an issuer-wide export for corroboration. Never count discovery or Company Facts as a verified primary.
- Read `plan.json` and preserve `plans` by content ID. The planner distinguishes requested and unrequested documents, conflicts and missing or restricted versions. An amendment retains all possible prior originals for the same period. Inspect ambiguities. No amendment silently replaces an observation. Exit code 2 requires checking requested gaps.
- One writer per store. HTTPS only, exact SEC host and path restrictions, no redirects, one second per request, at most three attempts for a temporary 503 response, cumulative ceiling of 250 or the lower configured cap. An authorization denial, 429 or denial page stops requests across reruns. No background work. The private log contains request hashes, times, counts and dispositions. No HTTP headers. A partial write never publishes a half-file as verified. Preserve the last successful plan when reviewing a failed update.

## Installed statements and research review

Use the `filings` extra for original inline statements (`python -m pip install ".[filings]"` from a checkout with permitted dependencies). The regular package can reopen stored financials without the optional XML reader. Keep the private settings, current rights, receipts, dated overrides and versioned store together. All examples below are offline.

```text
python -I -m valuation.ledger_cli accounts --offline --config accounts-settings.json --store trial
python -I -m valuation.ledger_cli read --offline --config reader-settings.json --store trial
python -I -m valuation.ledger_cli freeze --offline --config policy-settings.json --store trial
python -I -m valuation.ledger_cli price --offline --config settlement-settings.json --store trial
python -I -m valuation.ledger_cli report --offline --config review-settings.json --store trial
```

Use the same `rights` path in each setting. Keep the terminal private. The reader prints financial data. Other stages use canonical JSON content IDs (`valuation.history.digest`). Never construct a shared manifest from a private list.

1. Supply the `plan` ID from `plans`. Optional `profiles` keyed by issuer hold `decisions` arrays. A filed comparative can supply one otherwise missing flow only when the original period, scope and all shared values agree. Bind its field, exact observed keys, security, date range, rationale, exclusions, expiry and reversal. See `ledger_transform.review` and `apply_comparative`. Withdrawing that decision restores the missing field. Amendments require review. Missing or unsupported inputs remain in `accounts.json`. The first reader covers a limited family of annual and comparable interim presentations.
2. Supply `financial` from the accounts row and `cutoff`. The independent `financial_reader.trace` follows reported and derived components, including the signed annual plus current minus prior trailing bridge. Multiple locators for the same field corroborate one amount. Check the original context, unit and selection before aggregating.
3. Supply the `accounts` index ID and `assumptions` keyed by financial ID. The opt-in `standalone-1` policy requires a current assisted treasury-share intervention, exact `basis` digest of identity, accounts and share checks, explicit `hurdles` from the existing grid and `level-residual-1` continuation. The one-year method retains trailing operations, replaces nonoperating carry with the three-year median, pools taxes, scales replacement costs, holds the payout and shares fixed and detaches the reviewed prior-holder payment once. See `ledger_penman.forward` and `treasury_bridge.estimate`. The reported-income sensitivity changes the starting earnings only. Neither assumption establishes durable excess returns. Missing support withholds the estimate. Preserve `frozen.json` and immutable `frozen` entries.
4. Price is optional. Only the explicit price action can attach the reviewed settlement archive after freeze. Supply `limit` and a pinned `review` per `ledger_market.verify`, including the estimate ID, session, settlement, identity, distribution, instrument, dated evidence, expected archive digest, approval and narrow origin grant. The SEC archive lacks its own currency, adjustment and fallback flags. Establish ordinary principal-exchange pricing, USD, raw basis, calendar, class and entitlement independently. Reject contradictory evidence. The private `tiers-1` reader here supports one indicative Tier B origin. The existing strict reader and independent-origin route are unchanged. Automatic retrieval requires explicit `--acquire` and positive automation rights. The lookup rechecks every receipt and current grant. Retain the acquisition vintage separately from the historical session. Never pass the later publication into the forecast.
5. Supply a list of `frozen` index IDs and optional `quotes` keyed by estimate ID, with `comparison` and `vintage` from the price stage. The output folder is `reviews/<digest>`. It contains HTML and the matching JSON. A prior report is a static private export. Removing rights blocks future lookups, but cannot recall a copied page. Secure or delete exports as required. Rebuild without price rights to verify the financial and estimate IDs survive.

## Review packet for issue 6

Base `2da13d1`. Concurrent handoff `42ba162` added the live condition. Compare the feature tip against the base. Check the [progress evidence](PROGRESS.md#r11-01-evidence), `financial_store`, `ledger_intake`, `ledger_transform`, `financial_reader`, `ledger_penman`, `ledger_market`, `ledger_view` and `ledger_report` in that order. No migration of old stores is required. Revert to earlier authorized IDs or the existing local command. No new production default.

```text
python tools/check_plan.py
python tools/check_plan.py --next
python -m pytest -q tools/test_check_plan.py
python -m pytest -q -ra tests
python -m pytest -q --import-mode=importlib docs/reviews -o python_files=acceptance_cases.py
```

Repeat [clean installation and financial controls](../ACCEPTANCE.md#installed-wheel-and-financial-controls) separately. The public checkout has no entitlement to private filings or quotes. For authorized independent inspection use the private manifest and replay scripts. Require proof of both live receipts in the same store, the exact installed build, timestamp order, permission checks, source hashes, account and estimate IDs, independent inverse, denial replay and revocation. A comparison on an export in a copy supplies regression evidence only.

The matched installed local workflow covered 10 security dates from 5 securities and 5 issuers. Both baseline and repeat had 10 identities, 8 discoveries, 6 original and context passes, 8 mappings and reconciliations including aggregate paths, 7 modeled sensitivities and 3 valid prices and inversions. Two cases had partial source coverage. Two lacked the originals. One reconciled case lacked forward support. Four of seven estimates lacked an eligible quote. Coverage did not increase. The new store alone discovered 6 of 10 cases. Two had financial records, one reached a reconciled estimate only after assistance, and none had a live comparison. A partial later vintage and unrelated missing documents remain visible. The new route still rereads upstream bytes to check permissions and integrity. It is narrower than the prior workflow. No automatic transfer of one analyst decision to unrelated cases.

The independent archives retain three inherited failures in `a3d1fcf`, two pagination cases and one spaced amendment item. They remain exceptions. R10 holds and specialist exclusions still apply. Separate independent acceptance is mandatory.
